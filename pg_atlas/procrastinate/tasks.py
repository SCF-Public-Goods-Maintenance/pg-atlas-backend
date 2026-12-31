"""
Procrastinate task definitions for PG Atlas background processing.

Task hierarchy (queue names in brackets)::

    process_sbom_submission  [sbom]

    process_gitlog_batch  [gitlog]

    sync_opengrants  [opengrants]
      └─ process_project  [opengrants]
           └─ crawl_github_repo  [opengrants]
                 ├─ crawl_package_deps  [package-deps]
                 ├─ crawl_package_registry  [registry-crawl]
                 ├─ crawl_github_dependents  [registry-crawl]
                 └─ collect_maintenance_signals  [opengrants]

The bootstrap workers run ``package-deps`` and ``registry-crawl`` after
``opengrants`` has drained so that all ``Repo`` vertices and ``Project``
associations exist by the time downstream crawls execute.

SPDX-FileCopyrightText: 2026 PG Atlas contributors
SPDX-License-Identifier: MPL-2.0
"""

from __future__ import annotations

import datetime as dt
import logging
from dataclasses import asdict, replace
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

import httpx2
import yaml
from procrastinate.exceptions import AlreadyEnqueued
from sqlalchemy import func, select

from pg_atlas.config import settings
from pg_atlas.crawlers.base import USER_AGENT, AllPackagesFailed
from pg_atlas.crawlers.factory import build_registry_crawler, normalize_registry_system
from pg_atlas.db_models.base import ActivityStatus, ProjectType, RedirectPredicate, SubmissionStatus
from pg_atlas.db_models.project import Project
from pg_atlas.db_models.release import Release, preferred_latest_version, sorted_releases_desc
from pg_atlas.db_models.repo_vertex import ExternalRepo, RedirectVertex, Repo, RepoVertex
from pg_atlas.db_models.sbom_submission import SbomSubmission
from pg_atlas.db_models.session import get_session_factory
from pg_atlas.db_models.vertex_ops import get_vertex
from pg_atlas.gitlog.runtime import process_gitlog_repo_batch
from pg_atlas.ingestion.persist import parse_sbom_and_persist_graph, strip_purl_version
from pg_atlas.ingestion.sbom_coverage import get_root_sbom_coverage
from pg_atlas.procrastinate.app import app
from pg_atlas.procrastinate.depsdev import (
    DepsDevError,
    DepsDevProjectInfo,
    ProjectPackage,
    depsdev_session,
    get_package,
    get_project_batch,
    get_requirements,
)
from pg_atlas.procrastinate.github import (
    GitHubRepoMetadata,
    PackageReference,
    detect_packages_from_repo,
    fetch_repo_list,
    get_repo_fork_details,
    latest_version_from_repo,
    list_org_repos,
)
from pg_atlas.procrastinate.github_maintenance import (
    maintenance_host_repo,
    run_maintenance_collection,
)
from pg_atlas.procrastinate.opengrants import ScfProject, fetch_scf_projects
from pg_atlas.procrastinate.upserts import (
    absorb_external_repo,
    associate_repos_with_project,
    clear_project_repo_associations,
    demote_repo_to_redirect,
    find_repo_by_release_purl,
    persist_pushed_at,
    reconcile_pg_award,
    upsert_depends_on,
    upsert_external_repo,
    upsert_project,
    upsert_repo,
)

logger = logging.getLogger(__name__)

# TODO: refactor into single source of truth; should live in crawlers and depsdev.
REGISTRY_CRAWL_SYSTEMS = frozenset({"DART", "COMPOSER", "NPM", "CARGO", "PYPI"})
DEPSDEV_SUPPORTED_SYSTEMS = frozenset({"PYPI", "NPM", "CARGO", "MAVEN", "GO", "RUBYGEMS", "NUGET"})


# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------

_PROJECT_OVERRIDE_DIR = Path(__file__).parent.parent / "data" / "projects"

#: The only override file whose entries may set ``pg_award``; its entries default to ``True``.
_PG_PROPOSAL_OVERRIDE_FILE = "pg-proposal-overrides.yml"

_MAX_RELEASE_ENTRIES = 555


async def defer_with_lock(task: Any, queueing_lock: str, **kwargs: Any) -> bool:
    """
    Defer a Procrastinate task and suppress expected duplicate-lock noise.

    Returns ``True`` when a new job was enqueued, ``False`` when it was
    already present in the queue.
    """
    try:
        await task.configure(queueing_lock=queueing_lock).defer_async(**kwargs)
        return True

    except AlreadyEnqueued as exc:
        logger.warning(str(exc))
        return False


# ---------------------------------------------------------------------------
# Task: process_sbom_submission
# ---------------------------------------------------------------------------


@app.task(
    name="process_sbom_submission",
    aliases=["pg_atlas.procrastinate.tasks.process_sbom_submission"],
    queue="sbom",
)
async def process_sbom_submission(
    repository_claim: str,
    expected_status: str = SubmissionStatus.pending.value,
) -> None:
    """
    Process one repository-level SBOM backlog claim.

    Normal jobs select the latest ``pending`` submission for ``repository_claim``.
    Remaining older pending rows are marked ``skipped`` and linked to the selected
    latest row. Reprocessing jobs select the latest submission regardless of
    status, then verify that it matches ``expected_status``. Failed verification
    raises so the Procrastinate job stores the mismatch with its latest-row
    reference.

    The task never chains to another submission.
    """

    status_value = SubmissionStatus(expected_status)

    logger.info(f"process_sbom_submission: repository_claim={repository_claim} expected_status={status_value.value}")

    factory = get_session_factory()
    async with factory() as session:
        if status_value is SubmissionStatus.pending:
            submission = await session.scalar(
                select(SbomSubmission)
                .where(SbomSubmission.repository_claim == repository_claim)
                .where(SbomSubmission.status == SubmissionStatus.pending)
                .order_by(SbomSubmission.submitted_at.desc(), SbomSubmission.id.desc())
                .limit(1)
            )
            if submission is not None:
                older_pending = (
                    await session.scalars(
                        select(SbomSubmission)
                        .where(SbomSubmission.repository_claim == repository_claim)
                        .where(SbomSubmission.status == SubmissionStatus.pending)
                        .where(SbomSubmission.id != submission.id)
                    )
                ).all()
                for older_submission in older_pending:
                    older_submission.status = SubmissionStatus.skipped
                    older_submission.replaced_by_submission_id = submission.id
        else:
            submission = await session.scalar(
                select(SbomSubmission)
                .where(SbomSubmission.repository_claim == repository_claim)
                .order_by(SbomSubmission.submitted_at.desc(), SbomSubmission.id.desc())
                .limit(1)
            )
            if submission is not None and submission.status is not status_value:
                raise RuntimeError(
                    f"SBOM reprocessing status mismatch: repository_claim={repository_claim} "
                    f"latest_submission_id={submission.id} latest_status={submission.status.value} "
                    f"expected_status={status_value.value}"
                )

        if submission is None:
            logger.warning(
                f"process_sbom_submission found no matching submission: "
                f"repository_claim={repository_claim} expected_status={status_value.value}"
            )
            return

        canonical_id = f"pkg:github/{repository_claim}"
        vertex = await get_vertex(session, canonical_id)
        if isinstance(vertex, RedirectVertex):
            submission.status = SubmissionStatus.skipped
            submission.processed_at = None
            submission.error_detail = None
            submission.replaced_by_submission_id = None
            await session.commit()
            logger.info(f"Skipping SBOM processing for redirect vertex {canonical_id}")

            return

        await parse_sbom_and_persist_graph(
            session,
            submission.id,
            expected_status=status_value,
        )


# ---------------------------------------------------------------------------
# Task: process_gitlog_batch
# ---------------------------------------------------------------------------


@app.task(
    name="process_gitlog_batch",
    aliases=["pg_atlas.procrastinate.tasks.process_gitlog_batch"],
    queue="gitlog",
)
async def process_gitlog_batch(repo_ids: list[int], seed_run_ordinal: int = 0) -> None:
    """Process one gitlog batch using settings-driven runtime behavior."""

    logger.info(f"process_gitlog_batch: size={len(repo_ids)} seed_run_ordinal={seed_run_ordinal}")
    await process_gitlog_repo_batch(repo_ids, seed_run_ordinal=seed_run_ordinal)


# ---------------------------------------------------------------------------
# Task: sync_opengrants
# ---------------------------------------------------------------------------


@app.task(
    name="sync_opengrants",
    aliases=["pg_atlas.procrastinate.tasks.sync_opengrants"],
    queue="opengrants",
    queueing_lock="sync_opengrants",
)
async def sync_opengrants(
    extended_universe: bool = False,
    canonical_ids: list[str] | None = None,
) -> None:
    """
    Root bootstrap task: fetch all SCF projects and fan out.

    Loads the project overrides and reconciles ``Project.pg_award`` with
    the ``pg_award`` entries of all overrides, in every run (full and
    targeted) and before any OpenGrants request. Then fetches every SCF
    round from OpenGrants, deduplicates by ``projectId``, patches project
    data with their overrides, and defers one ``process_project`` task per
    project.
    """
    logger.info("sync_opengrants: starting")
    project_overrides = load_project_overrides()
    pg_award_canonical_ids = {key for key, entry in project_overrides.items() if entry["pg_award"]}
    pg_award_set_true, pg_award_set_false = await reconcile_pg_award(pg_award_canonical_ids)
    logger.info(f"sync_opengrants: pg_award reconciled: set_true={pg_award_set_true} set_false={pg_award_set_false}")

    async with httpx2.AsyncClient(timeout=60.0) as client:
        projects: list[ScfProject] = await fetch_scf_projects(client)

    # ----- Continue only with selected projects -----
    # use cases: testing and targeted reprocessing
    selected_canonical_ids = canonical_ids or []
    if selected_canonical_ids:
        requested_ids = set(selected_canonical_ids)
        projects = [project for project in projects if project.canonical_id in requested_ids]
        project_overrides = {key: val for key, val in project_overrides.items() if key in requested_ids}

        available_ids = {project.canonical_id for project in projects} | project_overrides.keys()
        missing_ids = requested_ids.difference(available_ids)
        if missing_ids:
            missing_ids_text = ", ".join(sorted(missing_ids))
            raise ValueError(
                f"sync_opengrants: canonical_id not found in OpenGrants results or in project overrides: {missing_ids_text}"
            )

    logger.info(f"sync_opengrants: {len(projects)} projects from OpenGrants")

    project_batch_data: list[dict[str, Any]] = []
    for proj in projects:
        # Enrich from manual mapping when an override is present.
        if proj.canonical_id in project_overrides:
            override = project_overrides.pop(proj.canonical_id)
            proj = _patched_project(proj, override)

        project_batch_data.append(
            {
                **asdict(proj),
                "extended_universe": extended_universe,
            }
        )

    # Add jobs for any overrides that are not in the OpenGrants list
    for canonical_id, fields in project_overrides.items():
        metadata = fields.pop("metadata", {})
        project_data = {
            "canonical_id": canonical_id,
            "git_repo_urls": list[str](),
            **fields,
            "project_metadata": metadata,
        }
        project_batch_data.append(project_data)

    await process_project.batch_defer_async(*project_batch_data)
    logger.info(f"sync_opengrants: deferred {len(project_batch_data)} process_project tasks")


# ---------------------------------------------------------------------------
# Task: process_project
# ---------------------------------------------------------------------------


@app.task(
    name="process_project",
    aliases=["pg_atlas.procrastinate.tasks.process_project"],
    queue="opengrants",
)
async def process_project(
    canonical_id: str,
    display_name: str,
    activity_status: str,
    git_owner_url: str | None,
    git_repo_urls: list[str],
    project_metadata: dict[str, Any] | None,
    category: str | None = None,
    extended_universe: bool = False,
    pg_award: bool = False,
) -> None:
    """
    Process a single SCF project.

        1. Upsert a ``Project`` row. ``sync_opengrants`` passes the resolved
             ``pg_award`` value on every job and bulk-reconciles existing rows before
             fetching OpenGrants; the upsert uses the value only for new rows.
    2. If category is "Education & Community", skip GitHub/deps.dev crawling.
    3. Otherwise, list GitHub repos, call deps.dev, and defer ``crawl_github_repo``.

    ``crawl_github_repo`` receives versionless package identities so it can:
    - reuse known package keys from deps.dev project mapping, and
    - still detect packages from repository manifests when deps.dev has no
        package coverage for a repository.

    Later in ``crawl_github_repo``, ``get_package`` is used to fetch default
    version and release metadata for these package identities.
    """
    logger.info(f"process_project: {display_name} ({canonical_id})")

    status = ActivityStatus(activity_status)

    # ----- Education & Community: upsert project row only, skip crawling -----
    if category == "Education & Community":
        await upsert_project(
            canonical_id=canonical_id,
            display_name=display_name,
            project_type=ProjectType.scf_project,
            activity_status=status,
            git_owner_url=git_owner_url,
            category=category,
            project_metadata=project_metadata,
            pg_award=pg_award,
        )
        logger.info(f"process_project: skipping crawl for Education & Community project {canonical_id}")
        return

    # ----- Resolve GitHub org + repos -----
    owner: str | None = None
    if git_owner_url:
        # "https://github.com/<owner>" → "<owner>"
        owner = git_owner_url.rstrip("/").rsplit("/", 1)[-1]

    repos_to_crawl: list[GitHubRepoMetadata] = []
    repo_urls_to_demote: list[str] = []
    repo_canonical_ids_to_keep: set[str] | None = None
    unavailable_repos: list[str] = []
    if owner:
        if extended_universe or not git_repo_urls:
            org_repos = list_org_repos(owner)
            for repo in org_repos:
                if repo.is_fork and repo.url not in git_repo_urls:
                    repo_urls_to_demote.append(repo.url)
                else:
                    repos_to_crawl.append(repo)
        else:
            repo_canonical_ids_to_keep = set()
            for repo_url in git_repo_urls:
                repo_full_name = urlsplit(repo_url).path.strip("/")
                repo_canonical_ids_to_keep.add(f"pkg:github/{repo_full_name}")

            repos_to_crawl, unavailable_repos = fetch_repo_list(git_repo_urls)
            repo_names = [repo.full_name for repo in repos_to_crawl]
            logger.info(f"Restricting {canonical_id} crawl to {repo_names}.")

    # ----- deps.dev GetProjectBatch -----
    # Build project IDs of the form "github.com/owner/repo".
    repo_project_ids = [f"github.com/{repo.full_name}" for repo in repos_to_crawl]

    depsdev_projects: dict[str, DepsDevProjectInfo] = {}
    if repo_project_ids:
        try:
            async with depsdev_session() as stub:
                depsdev_projects = await get_project_batch(
                    [pid.lower() for pid in repo_project_ids],
                    stub=stub,
                )

                for project_key, proj_info in depsdev_projects.items():
                    try:
                        await proj_info.populate_packages(stub=stub)
                    except DepsDevError as exc:
                        logger.warning(f"GetProjectPackageVersions failed for {project_key}: {exc}")

        except DepsDevError as exc:
            logger.warning(f"GetProjectBatch failed for {canonical_id}: {exc}")

    # ----- Determine project type -----
    has_packages = any(info.packages for info in depsdev_projects.values()) if depsdev_projects else False
    project_type = ProjectType.public_good if has_packages else ProjectType.scf_project

    # ----- Upsert Project row -----
    project_id = await upsert_project(
        canonical_id=canonical_id,
        display_name=display_name,
        project_type=project_type,
        activity_status=status,
        git_owner_url=git_owner_url,
        category=category,
        project_metadata=project_metadata,
        pg_award=pg_award,
    )

    # ----- Reconcile Repo associations for the restricted crawl -----
    if repo_canonical_ids_to_keep is not None:
        await clear_project_repo_associations(project_id, repo_canonical_ids_to_keep)

    if unavailable_repos:
        unavailable_canonical_ids = [f"pkg:github/{repo_name}" for repo_name in unavailable_repos]
        await associate_repos_with_project(unavailable_canonical_ids, project_id)

    # ----- Defer crawl_github_repo for each repo to crawl -----
    if repos_to_crawl:
        crawl_batch_data = (
            build_repo_defer_data(repo_info, project_id, depsdev_projects, pg_award=pg_award) for repo_info in repos_to_crawl
        )
        await crawl_github_repo.batch_defer_async(*crawl_batch_data)

    logger.info(f"process_project: deferred {len(repos_to_crawl)} crawl_github_repo tasks for {canonical_id}")

    # ----- Defer demote_fork_repo_to_redirect for each selected fork -----
    if repo_urls_to_demote:
        demote_batch_data = (dict[str, Any](github_repo_url=repo_url) for repo_url in repo_urls_to_demote)
        await demote_fork_repo_to_redirect.batch_defer_async(*demote_batch_data)

    logger.info(f"process_project: deferred {len(repo_urls_to_demote)} demote_fork_repo_to_redirect tasks for {canonical_id}")


# ---------------------------------------------------------------------------
# Task: demote_fork_repo_to_redirect
# ---------------------------------------------------------------------------


@app.task(
    name="demote_fork_repo_to_redirect",
    aliases=["pg_atlas.procrastinate.tasks.demote_fork_repo_to_redirect"],
    queue="opengrants",
)
async def demote_fork_repo_to_redirect(github_repo_url: str) -> None:
    """Demote a tracked GitHub fork to a redirect to its best available upstream vertex."""
    repo_full_name = urlsplit(github_repo_url).path.strip("/")
    if "/" not in repo_full_name:
        raise ValueError(f"Invalid GitHub repository URL: {github_repo_url}")

    repo_canonical_id = f"pkg:github/{repo_full_name}"
    session = get_session_factory()()

    try:
        vertex = await get_vertex(session, repo_canonical_id)
        if vertex is None or isinstance(vertex, RedirectVertex):
            return

        if not isinstance(vertex, Repo):
            raise ValueError(f"Fork vertex {repo_canonical_id} is not a Repo")

        parent_full_name, source_full_name = get_repo_fork_details(github_repo_url)
        target_vertex_id: int | None = None
        upstream_names = dict.fromkeys(name for name in (source_full_name, parent_full_name) if name)

        for upstream_name in upstream_names:
            upstream = await get_vertex(session, f"pkg:github/{upstream_name}")
            if isinstance(upstream, Repo):
                target_vertex_id = upstream.id
                break

        package_purls = list(
            dict.fromkeys(
                release.purl
                for release in vertex.releases or []
                if release.purl.startswith("pkg:") and not release.purl.lower().startswith("pkg:github/")
            )
        )
        if target_vertex_id is None:
            for package_purl in package_purls:
                package_vertex = await get_vertex(session, package_purl)
                if isinstance(package_vertex, ExternalRepo):
                    target_vertex_id = package_vertex.id
                    break

        if target_vertex_id is None and package_purls:
            target_vertex_id = await upsert_external_repo(
                session,
                canonical_id=package_purls[0],
                display_name=vertex.display_name,
                latest_version=vertex.latest_version,
            )

        if target_vertex_id is None:
            raise ValueError(f"Cannot resolve redirect target for fork {repo_canonical_id}")

        await demote_repo_to_redirect(
            session,
            repo_id=vertex.id,
            target_vertex_id=target_vertex_id,
            predicate=RedirectPredicate.fork_of,
        )
        await session.commit()
        logger.info(f"Demoted fork {repo_canonical_id} to redirect (target_vertex_id={target_vertex_id})")

    except Exception:
        await session.rollback()
        raise

    finally:
        await session.close()


# ---------------------------------------------------------------------------
# Task: crawl_github_repo
# ---------------------------------------------------------------------------


@app.task(
    name="crawl_github_repo",
    aliases=["pg_atlas.procrastinate.tasks.crawl_github_repo"],
    queue="opengrants",
)
async def crawl_github_repo(
    owner: str,
    repo: str,
    project_id: int,
    packages: list[dict[str, str]],
    adoption_stars: int,
    adoption_forks: int,
    pushed_at_isodt: str | None = None,
    observed_at_isodt: str | None = None,
    pg_award: bool = False,
) -> None:
    """
    Crawl a single GitHub repository.

    1. If ``packages`` is empty, detect packages from repo contents.
    2. For each package, check if it exists as ``ExternalRepo``; if so,
       promote it to ``Repo`` and link it to the project.
    3. Ensure a ``Repo`` vertex ``pkg:github/owner/repo`` exists.
    4. Defer ``crawl_package_deps`` for deps.dev-supported packages.
    5. Group registry-crawl packages by registry system and defer one
        ``crawl_package_registry`` task per supported system.
    6. Defer GitHub dependents crawl for PG Award repos
    7. Defer maintenance signal collection for PG Award repos

    ``pushed_at_isodt`` feeds both ``latest_commit_date`` and, together with
    ``observed_at_isodt`` (when the GitHub listing was fetched), the
    monotonic ``Repo.pushed_at`` writer ``persist_pushed_at``.

    Registry-supported ecosystems are crawled directly for adoption signals,
    even when they also flow through deps.dev for release and dependency data.
    Ecosystems without a direct registry crawler are logged for observability.
    """
    logger.info(f"crawl_github_repo: {owner}/{repo} (project_id={project_id})")

    # ----- Proceed with Deps.dev packages, or detect published packages from repo manifests -----
    package_refs = [PackageReference.from_payload(pkg) for pkg in packages]
    if not package_refs:
        package_refs = detect_packages_from_repo(owner, repo)
        logger.info(f"Detected {len(package_refs)} packages in {owner}/{repo}")

    depsdev_packages, registry_packages, unsupported_registry_packages = _partition_package_refs(package_refs)

    # ----- Build releases from deps.dev-supported package info -----
    releases: list[Release] = []
    depsdev_purls: dict[tuple[str, str], str] = {}
    async with depsdev_session() as stub:
        for pkg in depsdev_packages:
            system = pkg.system
            name = pkg.name

            try:
                pkg_info = await get_package(system, name, stub=stub)
                if pkg_info.purl:
                    depsdev_purls[(system, name)] = strip_purl_version(pkg_info.purl)

                for v in pkg_info.versions:
                    releases.append(
                        Release(
                            version=v.version,
                            release_date=v.published_at or "",
                            purl=strip_purl_version(v.purl),
                        )
                    )

            except DepsDevError:
                logger.debug(f"Package not found on deps.dev: {system}/{name}")

    releases = sorted_releases_desc(releases)

    if len(releases) > _MAX_RELEASE_ENTRIES:
        logger.warning(f"Truncating releases for {owner}/{repo} from {len(releases)} to {_MAX_RELEASE_ENTRIES} entries")
        releases = releases[:_MAX_RELEASE_ENTRIES]

    # ----- Determine latest_version -----
    if releases:
        latest_version = preferred_latest_version(releases)
    else:
        latest_version = latest_version_from_repo(owner, repo)

    # ----- Upsert the Repo vertex (pkg:github/owner/repo) -----
    repo_canonical_id = f"pkg:github/{owner}/{repo}"
    repo_url = f"https://github.com/{owner}/{repo}"

    parsed_commit_date: dt.datetime | None = None
    if pushed_at_isodt is not None:
        try:
            parsed_commit_date = dt.datetime.fromisoformat(pushed_at_isodt)
        except ValueError:
            logger.warning(f"crawl_github_repo: unparseable latest_commit_date={pushed_at_isodt!r}")

    repo_vertex_id = await upsert_repo(
        canonical_id=repo_canonical_id,
        display_name=repo,
        latest_version=latest_version,
        project_id=project_id,
        repo_url=repo_url,
        latest_commit_date=parsed_commit_date,
        adoption_stars=adoption_stars,
        adoption_forks=adoption_forks,
        releases=releases if releases else None,
    )

    # ----- Record the push observation (monotonic, with its observation time) -----
    parsed_observed_at: dt.datetime | None = None
    if observed_at_isodt is not None:
        try:
            parsed_observed_at = dt.datetime.fromisoformat(observed_at_isodt)
        except ValueError:
            logger.warning(f"crawl_github_repo: unparseable observed_at={observed_at_isodt!r}")

    if parsed_commit_date is not None and parsed_observed_at is not None:
        await persist_pushed_at(repo_vertex_id, parsed_commit_date, parsed_observed_at)

    # ----- For each package: absorb ExternalRepo if one exists -----
    # must happen for all packages regardless of system
    absorb_ids: list[str] = []
    seen_ids: set[str] = set()
    for pkg in package_refs:
        system = pkg.system
        name = pkg.name

        # Name-based ids match crawl_package_deps vertices; deps.dev purls
        # match SBOM-ingested vertices. Absorb both ids.
        # Package references from repository detection may not carry a purl.
        # FIXME: ensure and enforce that the purl is present on every PackageReference
        purl_type = _purl_type_for_system(system)
        if purl_type:
            pkg_canonical_id = f"pkg:{purl_type}/{name}"
        else:
            pkg_canonical_id = name.lower()

        if pkg_canonical_id not in seen_ids:
            seen_ids.add(pkg_canonical_id)
            absorb_ids.append(pkg_canonical_id)

        depsdev_purl = depsdev_purls.get((system, name))
        if depsdev_purl and depsdev_purl not in seen_ids:
            seen_ids.add(depsdev_purl)
            absorb_ids.append(depsdev_purl)

    for pkg_canonical_id in absorb_ids:
        # If an ExternalRepo exists for this id, absorb it into the
        # Repo vertex, re-pointing all DependsOn edges to preserve SBOM
        # and crawler edges.
        absorbed = await absorb_external_repo(pkg_canonical_id, repo_vertex_id)

        if absorbed:
            logger.info(f"Absorbed ExternalRepo {pkg_canonical_id} into Repo {repo_canonical_id}")

    # ----- Defer crawl_package_deps for deps.dev-supported packages -----
    for pkg in depsdev_packages:
        system = pkg.system
        name = pkg.name

        await defer_with_lock(
            crawl_package_deps,
            queueing_lock=f"{system}:{name}",
            system=system,
            package_name=name,
            source_repo_canonical_id=repo_canonical_id,
        )

    # ----- Defer crawl_package_registry for crawler-supported packages -----
    registry_packages_by_system: dict[str, set[str]] = {}
    for pkg in registry_packages:
        normalized_system = normalize_registry_system(pkg.system)
        if normalized_system is None:
            continue

        registry_packages_by_system.setdefault(normalized_system, set()).add(pkg.name)

    deferred_registry_tasks = 0
    for system, package_names in registry_packages_by_system.items():
        if system not in REGISTRY_CRAWL_SYSTEMS:
            continue

        enqueued = await defer_with_lock(
            crawl_package_registry,
            queueing_lock=f"registry:{repo_canonical_id}:{system}",
            system=system,
            package_names=sorted(package_names),
        )
        if enqueued:
            deferred_registry_tasks += 1

    unsupported_registry_purls = _build_registry_warning_purls(unsupported_registry_packages)
    for system, purls in sorted(unsupported_registry_purls.items()):
        joined_purls = " ".join(sorted(purls))
        logger.warning(f"registry-crawl unsupported ecosystem: system={system} purls={joined_purls}")

    # ----- Defer GitHub dependents crawl for PG Award repos when enabled -----
    if defer_github_dependents := pg_award and settings.GITHUB_DEPENDENTS_ENABLED:
        await defer_with_lock(
            crawl_github_dependents,
            queueing_lock=f"github-dependents:{owner}/{repo}",
            owner=owner,
            repo=repo,
        )

    # ----- Defer maintenance collection for eligible PG Award repos -----
    if defer_maintenance := (pg_award and settings.MAINTENANCE_METRIC_ENABLED and not maintenance_host_repo(owner, repo)):
        await defer_with_lock(
            collect_maintenance_signals,
            queueing_lock=f"maintenance:{owner}/{repo}",
            owner=owner,
            repo=repo,
        )

    summary_line = (
        f"crawl_github_repo: {owner}/{repo} - {len(package_refs)} packages, "
        f"deferred {len(depsdev_packages)} crawl_package_deps tasks, "
        f"deferred {deferred_registry_tasks} crawl_package_registry tasks"
    )
    if defer_github_dependents:
        summary_line += ", deferred crawl_github_dependents task"
    if defer_maintenance:
        summary_line += ", deferred collect_maintenance_signals task"

    logger.info(summary_line)


# ---------------------------------------------------------------------------
# Task: crawl_package_registry
# ---------------------------------------------------------------------------


@app.task(
    name="crawl_package_registry",
    aliases=["pg_atlas.procrastinate.tasks.crawl_package_registry"],
    queue="registry-crawl",
)
async def crawl_package_registry(
    system: str,
    package_names: list[str],
) -> None:
    """
    Crawl direct registry signals and persist package-level download metadata.

    This task is intentionally separate from deps.dev dependency crawling.
    It fetches package signals from source registries and records per-package
    download counts under the source repo metadata map
    (``adoption_downloads_by_purl``).

    It does not write scalar ``Repo.adoption_downloads`` directly; scalar
    reduction is performed by adoption materialization.
    """

    normalized_system = normalize_registry_system(system)
    if normalized_system is None:
        logger.warning(f"crawl_package_registry: unsupported system={system}")
        return

    session_factory = get_session_factory()
    async with httpx2.AsyncClient(
        timeout=httpx2.Timeout(settings.CRAWLER_TIMEOUT, connect=10.0),
        follow_redirects=True,
        headers={"User-Agent": USER_AGENT},
    ) as client:
        crawler = build_registry_crawler(
            normalized_system,
            client=client,
            session_factory=session_factory,
            rate_limit=settings.CRAWLER_RATE_LIMIT,
            max_retries=settings.CRAWLER_MAX_RETRIES,
        )

        if crawler is None:
            logger.warning(f"crawl_package_registry: no crawler available for system={normalized_system}")
            return

        result = await crawler.crawl_and_persist(package_names=package_names)

    logger.info(
        f"crawl_package_registry: system={normalized_system} packages={len(package_names)} "
        f"processed={result.packages_processed} errors={len(result.errors)}"
    )
    if result.packages_processed == 0:
        raise AllPackagesFailed(package_names)


# ---------------------------------------------------------------------------
# Task: crawl_github_dependents
# ---------------------------------------------------------------------------


@app.task(
    name="crawl_github_dependents",
    aliases=["pg_atlas.procrastinate.tasks.crawl_github_dependents"],
    queue="registry-crawl",
)
async def crawl_github_dependents(
    owner: str,
    repo: str,
) -> None:
    """
    Crawl the GitHub dependents page for one tracked repository.

    Scrapes ``github.com/{owner}/{repo}/network/dependents`` and persists the
    result as one ``GithubDependentsCrawlRun`` row plus
    ``GithubDependentObservation`` rows. Collection/audit only: no
    ``DependsOn`` edges, no ``RepoVertex`` creation, no metric change. Runs on
    the ``registry-crawl`` queue alongside the package-registry crawls.

    Raises ``AllPackagesFailed`` when the repository is not processed, so a
    systemic layout change fails the task visibly.
    """

    if not settings.GITHUB_DEPENDENTS_ENABLED or not await _repo_belongs_to_pg_award_project(owner, repo):
        logger.info(f"crawl_github_dependents: gate disallows {owner}/{repo} at execution time, skipping")
        return

    package_name = f"{owner}/{repo}"

    session_factory = get_session_factory()
    async with httpx2.AsyncClient(
        timeout=httpx2.Timeout(settings.CRAWLER_TIMEOUT, connect=10.0),
        follow_redirects=True,
        headers={"User-Agent": USER_AGENT},
    ) as client:
        crawler = build_registry_crawler(
            "GITHUB",
            client=client,
            session_factory=session_factory,
            rate_limit=settings.CRAWLER_RATE_LIMIT,
            max_retries=settings.CRAWLER_MAX_RETRIES,
        )

        if crawler is None:
            logger.warning("crawl_github_dependents: no crawler available for GITHUB")
            return

        result = await crawler.crawl_and_persist(package_names=[package_name])

    logger.info(f"crawl_github_dependents: {package_name} processed={result.packages_processed} errors={len(result.errors)}")
    if result.packages_processed == 0:
        raise AllPackagesFailed([package_name])


# ---------------------------------------------------------------------------
# Task: collect_maintenance_signals
# ---------------------------------------------------------------------------


@app.task(
    name="collect_maintenance_signals",
    aliases=["pg_atlas.procrastinate.tasks.collect_maintenance_signals"],
    queue="opengrants",
)
async def collect_maintenance_signals(
    owner: str,
    repo: str,
) -> None:
    """
    Collect GitHub maintenance signals for one tracked repository.

    Persists issue/PR responsiveness cohorts, backlog snapshots, tracker
    applicability, and the release-date fallback under
    ``Repo.repo_metadata["maintenance_signals"]``, plus the ``Repo.pushed_at``
    column. Ranking happens later in ``materialize_maintenance``. Runs on the
    ``opengrants`` queue because it needs the authenticated ``GITHUB_TOKEN``
    that queue's worker carries.

    Re-checks the enable flag, PG Award project membership, and host-repository
    exclusion at execution time, so already-queued work respects current state.
    """

    if (
        not settings.MAINTENANCE_METRIC_ENABLED
        or maintenance_host_repo(owner, repo)
        or not await _repo_belongs_to_pg_award_project(owner, repo)
    ):
        logger.info(f"collect_maintenance_signals: gate disallows {owner}/{repo} at execution time, skipping")
        return

    # The per-repo summary line (requests, signal states) is logged by
    # run_maintenance_collection, shared with the CLI path.
    await run_maintenance_collection(owner, repo)


async def _repo_belongs_to_pg_award_project(owner: str, repo: str) -> bool:
    """
    Return whether the currently associated Project marks this GitHub repo as PG Award.

    Repositories with no tracked Repo row, no Project association, or a false
    ``Project.pg_award`` flag are ineligible.
    """

    canonical_id = f"pkg:github/{owner}/{repo}".lower()
    factory = get_session_factory()
    async with factory() as session:
        project_id = await session.scalar(
            select(Project.id)
            .join(Repo, Repo.project_id == Project.id)
            .where(func.lower(Repo.canonical_id) == canonical_id, Project.pg_award.is_(True))
            .limit(1)
        )

    return project_id is not None


# ---------------------------------------------------------------------------
# Task: crawl_package_deps
# ---------------------------------------------------------------------------


@app.task(
    name="crawl_package_deps",
    aliases=["pg_atlas.procrastinate.tasks.crawl_package_deps"],
    queue="package-deps",
)
async def crawl_package_deps(
    system: str,
    package_name: str,
    source_repo_canonical_id: str,
) -> None:
    """
    Fetch dependencies for a package and upsert graph vertices + edges.

    1. Call deps.dev ``GetPackage`` to find the default version.
    2. Call deps.dev ``GetRequirements`` for that version.
    3. For each requirement:
       - Look up the dep's package PURL in existing Repos' ``releases``.
       - If found → edge to that Repo; recurse only if it has a ``project_id``.
       - If not found → upsert ``ExternalRepo``; no recursion.
       - Upsert ``DependsOn`` edge with ``confidence=inferred_shadow``.
    """
    logger.info(f"crawl_package_deps: {system}/{package_name}")

    # ----- Get package info to find default version -----
    async with depsdev_session() as stub:
        try:
            pkg_info = await get_package(system, package_name, stub=stub)
        except DepsDevError as exc:
            logger.warning(f"Skipping {system}/{package_name} - package not found: {exc}")
            return

        version = pkg_info.default_version
        if not version:
            logger.warning(f"No default version for {system}/{package_name} - skipping")
            return

        # ----- Get requirements -----
        try:
            reqs = await get_requirements(system, package_name, version, stub=stub)
        except DepsDevError as exc:
            logger.warning(f"Failed to get requirements for {system}/{package_name}@{version}: {exc}")
            return

    if not reqs:
        logger.info(f"No requirements for {system}/{package_name}@{version}")

        return

    # ----- Resolve source vertex ID from explicit caller argument -----
    factory = get_session_factory()
    session = factory()

    try:
        result = await session.execute(
            select(RepoVertex.id).where(func.lower(RepoVertex.canonical_id) == source_repo_canonical_id.lower())
        )
        row = result.one_or_none()

        if row is None:
            logger.warning(f"Source vertex {source_repo_canonical_id} not found - skipping deps")
            return

        source_vertex_id: int = row[0]
        covered_repo_ids = await get_root_sbom_coverage(session, {source_vertex_id})
        source_covered = source_vertex_id in covered_repo_ids

        # ----- Process each requirement -----
        for req in reqs:
            if source_covered:
                continue

            dep_purl_type = _purl_type_for_system(req.system)
            dep_canonical_id = f"pkg:{dep_purl_type}/{req.name}" if dep_purl_type else req.name.lower()

            if dep_canonical_id.lower() == source_repo_canonical_id.lower():
                logger.debug(f"Skipping self-recursive dependency {dep_canonical_id}")
                continue

            # Look up the dependency's package PURL in existing Repos' releases.
            repo_match = await find_repo_by_release_purl(dep_canonical_id)

            if repo_match is not None:
                dep_vertex_id, repo_canonical_id, project_id = repo_match

                await upsert_depends_on(
                    session=session,
                    in_vertex_id=source_vertex_id,
                    out_vertex_id=dep_vertex_id,
                    version_range=req.version_constraint,
                    sbom_coverage_checked=True,
                )
                # Recurse only if the Repo belongs to a tracked Project.
                if project_id is not None:
                    await defer_with_lock(
                        crawl_package_deps,
                        queueing_lock=f"{req.system}:{req.name}",
                        system=req.system,
                        package_name=req.name,
                        source_repo_canonical_id=repo_canonical_id,
                    )

            else:
                # External dependency — upsert ExternalRepo, no recursion.
                dep_vertex_id = await upsert_external_repo(
                    session=session,
                    canonical_id=dep_canonical_id,
                    display_name=req.name,
                    latest_version=req.version_constraint,
                )
                await upsert_depends_on(
                    session=session,
                    in_vertex_id=source_vertex_id,
                    out_vertex_id=dep_vertex_id,
                    version_range=req.version_constraint,
                    sbom_coverage_checked=True,
                )

        await session.commit()

    finally:
        await session.close()

    logger.info(f"crawl_package_deps: {system}/{package_name}@{version} - {len(reqs)} deps processed")


# ---------------------------------------------------------------------------
# PURL type mapping (system → PURL type component)
# ---------------------------------------------------------------------------
# FIXME: duplication with DEPSDEV_SUPPORTED_SYSTEMS and REGISTRY_CRAWL_SYSTEMS


def _purl_type_for_system(system: str) -> str | None:
    """
    Map an upper-case system name to the PURL type component.

    >>> _purl_type_for_system("PYPI")
    'pypi'
    >>> _purl_type_for_system("NPM")
    'npm'
    """
    _map = {
        "PYPI": "pypi",
        "NPM": "npm",
        "CARGO": "cargo",
        "MAVEN": "maven",
        "GO": "golang",
        "RUBYGEMS": "gem",
        "NUGET": "nuget",
        "DART": "pub",
        "COMPOSER": "composer",
    }
    return _map.get(system.upper())


def _purl_for_package(system: str, name: str) -> str:
    """
    Build a best-effort PURL for one system/package pair.
    """

    purl_type = _purl_type_for_system(system)
    if purl_type is None:
        return name

    return f"pkg:{purl_type}/{name}"


def _partition_package_refs(
    package_refs: list[PackageReference],
) -> tuple[list[PackageReference], list[PackageReference], list[PackageReference]]:
    """
    Split package references by processing path.

    Returns ``(depsdev_packages, registry_packages, unsupported_registry_packages)``.

    One package reference may appear in both the deps.dev and registry lists
    when the ecosystem supports both flows. The third list contains only
    packages that lack a direct registry crawler.
    """

    depsdev_packages: list[PackageReference] = []
    registry_packages: list[PackageReference] = []
    unsupported_registry_packages: list[PackageReference] = []

    for package_ref in package_refs:
        system = package_ref.system.upper()
        if system in DEPSDEV_SUPPORTED_SYSTEMS:
            depsdev_packages.append(package_ref)

        normalized_registry_system = normalize_registry_system(system)
        if normalized_registry_system in REGISTRY_CRAWL_SYSTEMS:
            registry_packages.append(package_ref)
            continue

        unsupported_registry_packages.append(package_ref)

    return depsdev_packages, registry_packages, unsupported_registry_packages


def _build_registry_warning_purls(package_refs: list[PackageReference]) -> dict[str, set[str]]:
    """Build grouped warning payload for registry-unsupported package references."""

    grouped_purls: dict[str, set[str]] = {}
    for package_ref in package_refs:
        purl = package_ref.purl or _purl_for_package(package_ref.system, package_ref.name)
        grouped_purls.setdefault(package_ref.system.upper(), set()).add(purl)

    return grouped_purls


# ---------------------------------------------------------------------------
# Mapping file helpers
# ---------------------------------------------------------------------------


def load_project_overrides() -> dict[str, dict[str, Any]]:
    """
    Load all YAML files containing project overrides.

    Returns a dict mapping ``canonical_id`` → override field dict (e.g. display_name,
    activity_status, git_owner_url, git_repo_url, metadata, pg_award).

    Every entry carries a resolved boolean ``pg_award``: entries of
    ``pg-proposal-overrides.yml`` take their ``pg_award`` value and default to
    ``True``; entries of every other file are ``False``.

    Raises ValueError if a project key is encountered in multiple files, if a
    file other than ``pg-proposal-overrides.yml`` sets ``pg_award``, if a
    ``pg_award`` value is not a boolean, or if ``pg-proposal-overrides.yml`` is
    not found in the override directory.
    """
    if not (_PROJECT_OVERRIDE_DIR / _PG_PROPOSAL_OVERRIDE_FILE).is_file():
        raise ValueError(f"Project override file {_PG_PROPOSAL_OVERRIDE_FILE!r} not found in {str(_PROJECT_OVERRIDE_DIR)!r}")

    overrides: dict[str, dict[str, Any]] = {}
    override_sources: dict[str, str] = {}
    for yml_file in _PROJECT_OVERRIDE_DIR.glob("*.yml"):
        with yml_file.open() as f:
            data: dict[str, dict[str, Any]] = yaml.safe_load(f) or {}
            if data:
                schema_val = data.pop("$schema")
                logger.info(f"loading overrides from {yml_file.name} with schema {schema_val}")

        is_proposal_file = yml_file.name == _PG_PROPOSAL_OVERRIDE_FILE
        for key, entry in data.items():
            if key in overrides:
                raise ValueError(f"Duplicate project override key {key!r} in {override_sources[key]!r} and {yml_file.name!r}")

            override_sources[key] = yml_file.name
            if "pg_award" in entry and not is_proposal_file:
                raise ValueError(
                    f"Project override key {key!r} in {yml_file.name!r} sets 'pg_award', "
                    f"which only {_PG_PROPOSAL_OVERRIDE_FILE!r} may set"
                )

            pg_award = entry.get("pg_award", is_proposal_file)
            if not isinstance(pg_award, bool):
                raise ValueError(
                    f"Project override key {key!r} in {yml_file.name!r} has a non-boolean 'pg_award': {pg_award!r}"
                )

            entry["pg_award"] = pg_award

        overrides |= data

    return overrides


def _patched_project(project: ScfProject, patch: dict[str, Any]) -> ScfProject:
    metadata: dict[str, Any] | None = patch.pop("metadata", None)
    updated_project = replace(project, **patch)
    if metadata:
        updated_project.project_metadata |= metadata

    return updated_project


# ---------------------------------------------------------------------------
# Batch defer helpers
# ---------------------------------------------------------------------------


def build_repo_defer_data(
    repo_info: GitHubRepoMetadata,
    project_id: int,
    projects_info: dict[str, DepsDevProjectInfo],
    *,
    pg_award: bool = False,
) -> dict[str, Any]:
    """Build serializable crawl task arguments, including resolved project eligibility."""

    repo_full = repo_info.full_name
    depsdev_key = f"github.com/{repo_full}".lower()
    depsdev_info = projects_info.get(depsdev_key)

    packages: list[ProjectPackage] = []
    adoption_stars = repo_info.stars
    adoption_forks = repo_info.forks
    # normalize datetime to UTC before DB persistence
    pushed_at_utc: dt.datetime | None = None
    if repo_info.pushed_at:
        pushed_at_utc = repo_info.pushed_at.astimezone(dt.UTC)

    observed_at_utc: dt.datetime | None = None
    if repo_info.observed_at:
        observed_at_utc = repo_info.observed_at.astimezone(dt.UTC)

    if depsdev_info:
        packages = depsdev_info.packages
        adoption_stars = max(adoption_stars, depsdev_info.stars_count)
        adoption_forks = max(adoption_forks, depsdev_info.forks_count)

    parts = repo_full.split("/", 1)
    repo_owner = parts[0]
    repo_name = parts[1] if len(parts) > 1 else repo_full

    return dict(
        owner=repo_owner,
        repo=repo_name,
        project_id=project_id,
        pg_award=pg_award,
        packages=[asdict(pkg) for pkg in packages],
        pushed_at_isodt=pushed_at_utc.isoformat() if pushed_at_utc is not None else None,
        observed_at_isodt=observed_at_utc.isoformat() if observed_at_utc is not None else None,
        adoption_stars=adoption_stars,
        adoption_forks=adoption_forks,
    )
