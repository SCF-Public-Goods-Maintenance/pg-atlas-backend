"""
SBOM persistence flow for PostgreSQL-backed ingestion.

The HTTP request thread now owns only the synchronous admission steps:

0.  Check for an existing non-failed submission with the same repository and
    SBOM content hash; if it exists, record a duplicate ``SbomSubmission`` row
    and skip further processing.
1.  Store the raw SBOM bytes as an artifact (filesystem for local dev / CID
    for prod).
2.  Parse and validate the SPDX 2.3 document; on failure create a ``failed``
    ``SbomSubmission`` row so the payload is retained for manual triage.
3.  Create and commit a ``pending`` ``SbomSubmission`` audit row.
4.  Defer background processing to the dedicated Procrastinate ``sbom`` queue.

The worker path then owns the heavy graph mutation steps:

5.  Re-read the stored artifact and re-validate it.
6.  Upsert the submitting ``Repo`` vertex (canonical_id derived from the OIDC
    ``repository`` claim as ``pkg:github/owner/repo``).
7.  Resolve declared package PURLs to known ``Repo`` releases, upsert unmatched
    packages as ``ExternalRepo`` vertices, and map SPDX package ids to graph
    vertices.
8.  Bulk-replace outgoing ``DependsOn`` edges from the submitting repo and
    upsert any nested package-to-package ``DEPENDS_ON`` edges present in the
    SPDX relationships.
9.  Mark the ``SbomSubmission`` as ``processed`` and commit.

If any request-thread or worker step fails, the relevant ``SbomSubmission`` row
is marked ``failed`` with preserved error detail so the raw artifact remains
available for diagnosis.

SPDX-FileCopyrightText: 2026 PG Atlas contributors
SPDX-License-Identifier: MPL-2.0
"""

from __future__ import annotations

import datetime as dt
import hashlib
import logging
from collections.abc import Sequence
from typing import Any, TypedDict

from pydantic import BaseModel
from spdx_tools.spdx.model import Package
from sqlalchemy import delete, func, select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import make_transient

from pg_atlas.db_models.base import EdgeConfidence, SubmissionStatus, Visibility
from pg_atlas.db_models.depends_on import DependsOn
from pg_atlas.db_models.repo_vertex import Repo, RepoVertex
from pg_atlas.db_models.sbom_submission import SbomSubmission
from pg_atlas.db_models.vertex_ops import upsert_external_repo
from pg_atlas.ingestion.queue import defer_sbom_processing
from pg_atlas.ingestion.spdx import ParsedSbom, SpdxValidationError, parse_and_validate_spdx
from pg_atlas.procrastinate.upserts import find_repos_by_release_purls
from pg_atlas.storage.artifacts import read_artifact, store_artifact

logger = logging.getLogger(__name__)


class _DependsOnUpsertRow(TypedDict):
    """Typed payload for one nested ``DependsOn`` upsert row."""

    in_vertex_id: int
    out_vertex_id: int
    version_range: str | None
    confidence: EdgeConfidence


class SbomQueueingError(RuntimeError):
    """Raised when a validated SBOM could not be deferred for background processing."""


# ---------------------------------------------------------------------------
# ID helpers
# ---------------------------------------------------------------------------


def canonical_id_for_github_repo(repository: str) -> str:
    """
    Derive a PURL-style canonical ID for a GitHub repository from an OIDC claim.

    Args:
        repository: The OIDC ``repository`` claim, e.g. ``"owner/repo"``.

    Returns:
        A version-less PURL, e.g. ``"pkg:github/owner/repo"``.
    """
    return f"pkg:github/{repository}"


def _purl_from_external_refs(pkg: Package) -> str | None:
    """
    Extract the first PURL locator from an SPDX package's ``external_references``.

    Returns the locator string if any external reference has a type that
    contains ``"purl"`` (case-insensitive), otherwise ``None``.
    """
    for ref in pkg.external_references:
        ref_type = str(ref.reference_type).lower()
        if "purl" in ref_type:
            return str(ref.locator)

    return None


def strip_purl_version(purl: str) -> str:
    """
    Strip the ``@version`` suffix from a PURL to produce a normalized package ID.

    Examples::

        "pkg:pypi/requests@2.32.0"  →  "pkg:pypi/requests"
        "pkg:github/owner/repo@main"  →  "pkg:github/owner/repo"
        "pkg:npm/%40scope/pkg@1.0"  →  "pkg:npm/%40scope/pkg"
    """
    if "@" in purl:
        return purl[: purl.rindex("@")]

    return purl


def normalize_spdx_package_id(pkg: Package) -> tuple[str, str | None]:
    """
    Normalize an SPDX package ID and return its PURL, if available.

    The normalized ID is the versionless PURL when one is present, or the
    lower-cased package name otherwise. It is for mapping SPDX package
    references and is not suitable as a ``Repo.canonical_id``.

    Args:
        pkg: A ``spdx_tools.spdx.model.Package`` instance.

    Returns:
        The normalized package ID and the original PURL, or ``None`` if absent.
    """
    purl = _purl_from_external_refs(pkg)
    if purl:
        return strip_purl_version(purl), purl

    return pkg.name.lower(), None


def _version_for_spdx_package(pkg: Package) -> str:
    """
    Return the version string for an SPDX package, or ``""`` if unavailable.

    spdx-tools represents absent or non-assertable values as ``None``,
    ``"NOASSERTION"``, or ``"NONE"``; all are normalised to ``""``.
    """
    version = pkg.version
    if version is None:
        return ""

    v = str(version)
    if v.upper() in ("NOASSERTION", "NONE"):
        return ""

    return v


def _repo_url_for_spdx_package(pkg: Package) -> str | None:
    """
    Return the download URL for an SPDX package if it looks like an actual URL.

    Returns ``None`` for ``"NOASSERTION"`` / ``"NONE"`` entries.
    """
    loc_str = str(pkg.download_location)
    if loc_str.upper() in ("NOASSERTION", "NONE"):
        return None

    if loc_str.startswith(("http", "git+")):
        return loc_str

    return None


# ---------------------------------------------------------------------------
# DB helpers — SELECT-then-INSERT/UPDATE upsert patterns
# ---------------------------------------------------------------------------


async def _upsert_repo(
    session: AsyncSession,
    canonical_id: str,
    display_name: str,
    latest_version: str,
    repo_url: str | None,
) -> Repo:
    """
    Insert a ``Repo`` vertex or update its mutable columns if it already exists.

    Uses a SELECT-then-INSERT/UPDATE pattern that is safe with SQLAlchemy JTI.
    ``session.flush()`` is called so that the returned object has its ``id``
    populated before the caller uses it.
    """
    result = await session.execute(select(Repo).where(func.lower(Repo.canonical_id) == func.lower(canonical_id)))
    repo = result.scalar_one_or_none()
    if repo is None:
        repo = Repo(
            canonical_id=canonical_id,
            display_name=display_name,
            visibility=Visibility.public,
            latest_version=latest_version,
            repo_url=repo_url,
        )
        session.add(repo)
    else:
        repo.display_name = display_name
        if latest_version:
            repo.latest_version = latest_version
        if repo_url:
            repo.repo_url = repo_url

    await session.flush()

    return repo


async def _replace_root_depends_on_edges(
    session: AsyncSession,
    source_id: int,
    dep_vertex_ids: dict[int, str],
) -> None:
    """
    Bulk-replace all root ``DependsOn`` edges originating from ``source_id``.

    Reconciles every existing outgoing edge for the submitting repo against
    the full set declared in the current SBOM. Unchanged edges are untouched;
    only missing, changed, or newly declared edges are mutated.

    Args:
        session: Active ``AsyncSession`` already in a transaction.
        source_id: ``repo_vertices.id`` of the submitting Repo.
        dep_vertex_ids: Mapping of ``vertex_id`` to ``version_range`` for
            the declared dependencies.  ``version_range`` may be an empty
            string, stored as ``NULL``.
    """
    existing_rows = (await session.execute(select(DependsOn).where(DependsOn.in_vertex_id == source_id))).scalars().all()
    existing_by_target = {edge.out_vertex_id: edge for edge in existing_rows}
    wanted_targets = set(dep_vertex_ids)

    missing_targets = sorted(set(existing_by_target) - wanted_targets)
    if missing_targets:
        await session.execute(
            delete(DependsOn).where(
                DependsOn.in_vertex_id == source_id,
                DependsOn.out_vertex_id.in_(missing_targets),
            )
        )

    for out_id in sorted(wanted_targets & set(existing_by_target)):
        wanted_range = dep_vertex_ids[out_id] or None
        existing = existing_by_target[out_id]
        if existing.version_range != wanted_range or existing.confidence != EdgeConfidence.verified_sbom:
            await session.execute(
                update(DependsOn)
                .where(
                    DependsOn.in_vertex_id == source_id,
                    DependsOn.out_vertex_id == out_id,
                )
                .values(
                    version_range=wanted_range,
                    confidence=EdgeConfidence.verified_sbom,
                )
            )

    for out_id in sorted(wanted_targets - set(existing_by_target)):
        edge = DependsOn(
            in_vertex_id=source_id,
            out_vertex_id=out_id,
            version_range=dep_vertex_ids[out_id] or None,
            confidence=EdgeConfidence.verified_sbom,
        )
        session.add(edge)

    await session.flush()


async def _upsert_depends_on_edges(
    session: AsyncSession,
    edges: Sequence[tuple[int, int, str]],
) -> None:
    """
    Insert or update nested ``DependsOn`` edges with deterministic lock order.

    Nested SPDX edges are persisted with one PostgreSQL upsert statement rather
    than one ORM round trip per edge. The batch is deduplicated and sorted by
    the composite key so concurrent SBOM ingests acquire row locks in a stable
    order.
    """

    if not edges:
        return

    deduped_rows: dict[tuple[int, int], _DependsOnUpsertRow] = {}
    for source_id, target_id, version_range in edges:
        deduped_rows[(source_id, target_id)] = {
            "in_vertex_id": source_id,
            "out_vertex_id": target_id,
            "version_range": version_range or None,
            "confidence": EdgeConfidence.verified_sbom,
        }

    ordered_rows = [deduped_rows[key] for key in sorted(deduped_rows)]
    insert_stmt = pg_insert(DependsOn).values(ordered_rows)
    upsert_stmt = insert_stmt.on_conflict_do_update(
        index_elements=[DependsOn.in_vertex_id, DependsOn.out_vertex_id],
        set_={
            "version_range": insert_stmt.excluded.version_range,
            "confidence": insert_stmt.excluded.confidence,
        },
    )

    await session.execute(upsert_stmt)

    await session.flush()


def _github_hosted_package_candidate(package_id: str) -> str | None:
    """
    Derive a GitHub lookup for supported root Swift and Go package paths.
    """

    if not package_id.startswith(("pkg:swift/", "pkg:golang/")):
        return None

    parts = package_id.split("/", 1)[1].split("/")
    if len(parts) != 3 or parts[0].lower() != "github.com":
        return None

    if any(not part or part in {".", ".."} or any(char in part for char in "?#%") for part in parts[1:]):
        return None

    return f"pkg:github/{parts[1]}/{parts[2]}".lower()


async def _upsert_sbom_vertices(
    session: AsyncSession,
    sbom: ParsedSbom,
    submitting_canonical_id: str,
    submitting_repo: Repo,
) -> tuple[dict[str, int], dict[int, str]]:
    """
    Upsert package vertices and map SPDX ids to graph vertex ids.

    GitHub-namespaced references link to an existing vertex by canonical ID;
    missing GitHub vertices are warned about and skipped. Other references with
    PURLs link to a Repo whose releases contain that PURL. Unmatched references
    are upserted as ExternalRepos. GitHub-hosted Swift and Go packages also resolve to
    a tracked Repo case-insensitively, preserving their original ecosystem
    identity when no match exists. References without a PURL are warned about
    before using their normalized package ID for that fallback.

    Non-root package vertices are deduplicated by normalized package ID and
    processed in normalized-ID order. This reduces redundant updates and keeps
    row-lock acquisition stable across concurrent SBOM ingests.
    """

    spdx_id_to_vertex_id: dict[str, int] = {}
    vertex_versions: dict[int, str] = {}

    normalized_inputs: dict[str, tuple[str, str, str | None]] = {}
    normalized_spdx_ids: dict[str, list[str]] = {}
    github_canonical_ids: set[str] = set()
    release_purl_lookups: set[str] = set()
    github_package_candidates: dict[str, str] = {}

    for pkg in sbom.document.packages:
        normalized_package_id, pkg_purl = normalize_spdx_package_id(pkg)
        pkg_spdx_id = pkg.spdx_id
        if normalized_package_id == submitting_canonical_id:
            spdx_id_to_vertex_id[pkg_spdx_id] = submitting_repo.id
            continue

        if normalized_package_id.startswith("pkg:github/"):
            github_canonical_ids.add(normalized_package_id)
        elif candidate := _github_hosted_package_candidate(normalized_package_id):
            github_package_candidates[normalized_package_id] = candidate
        elif pkg_purl:
            release_purl_lookups.add(normalized_package_id)
        else:
            logger.warning(f"SBOM for {submitting_canonical_id} references {normalized_package_id} without a PURL")

        version = _version_for_spdx_package(pkg)
        repo_url = _repo_url_for_spdx_package(pkg)
        normalized_inputs[normalized_package_id] = (str(pkg.name), version, repo_url)
        normalized_spdx_ids.setdefault(normalized_package_id, []).append(pkg_spdx_id)

    matching_repos_by_purl = await find_repos_by_release_purls(sorted(release_purl_lookups), session=session)
    github_vertices: dict[str, RepoVertex] = {}
    if github_canonical_ids:
        github_identity_keys = sorted({canonical_id.lower() for canonical_id in github_canonical_ids})
        github_vertices = {
            vertex.canonical_id.lower(): vertex
            for vertex in (
                await session.scalars(select(RepoVertex).where(func.lower(RepoVertex.canonical_id).in_(github_identity_keys)))
            ).all()
        }

    matched_github_package_repos: dict[str, Repo] = {}
    if github_package_candidates:
        candidates = sorted(set(github_package_candidates.values()))
        matched_github_package_repos = {
            repo.canonical_id.lower(): repo
            for repo in (await session.scalars(select(Repo).where(func.lower(Repo.canonical_id).in_(candidates)))).all()
        }

    for normalized_package_id in sorted(normalized_inputs):
        display_name, version, repo_url = normalized_inputs[normalized_package_id]
        dep_vertex_id: int

        if normalized_package_id.startswith("pkg:github/"):
            # possible in theory through the Dependency Submission API
            # not yet observed in practice; most snapshot generators exclude git URL installs
            dep_vertex = github_vertices.get(normalized_package_id.lower())
            if dep_vertex is None:
                logger.warning(
                    f"SBOM for {submitting_canonical_id} references {normalized_package_id}"
                    " but that Repo vertex has not yet been created"
                )
                continue

            dep_vertex_id = dep_vertex.id
        elif matching_repo := matching_repos_by_purl.get(normalized_package_id):
            dep_vertex_id = matching_repo[0]
        elif github_package_repo := matched_github_package_repos.get(github_package_candidates.get(normalized_package_id, "")):
            dep_vertex_id = github_package_repo.id
        else:
            try:
                dep_vertex = await upsert_external_repo(
                    session,
                    canonical_id=normalized_package_id,
                    display_name=display_name,
                    latest_version=version,
                    repo_url=repo_url,
                )
            except ValueError as exc:
                logger.warning(exc)
                continue

            dep_vertex_id = dep_vertex.id

        for pkg_spdx_id in normalized_spdx_ids[normalized_package_id]:
            spdx_id_to_vertex_id[pkg_spdx_id] = dep_vertex_id

        vertex_versions[dep_vertex_id] = version

    for root_spdx_id in sbom.root_spdx_ids:
        spdx_id_to_vertex_id[root_spdx_id] = submitting_repo.id

    return spdx_id_to_vertex_id, vertex_versions


def _plan_sbom_edges(
    sbom: ParsedSbom,
    submitting_repo_id: int,
    spdx_id_to_vertex_id: dict[str, int],
    vertex_versions: dict[int, str],
) -> tuple[dict[int, str], list[tuple[int, int, str]]]:
    """
    Return root replacement edges and nested relationship edges for one SBOM.
    """

    if not sbom.dependency_relationships:
        return vertex_versions, []

    root_edge_targets: dict[int, str] = {}
    nested_edge_targets: dict[tuple[int, int], str] = {}

    for relationship in sbom.dependency_relationships:
        source_vertex_id = spdx_id_to_vertex_id.get(relationship.source_spdx_id)
        target_vertex_id = spdx_id_to_vertex_id.get(relationship.target_spdx_id)
        if source_vertex_id is None or target_vertex_id is None or source_vertex_id == target_vertex_id:
            continue

        version_range = vertex_versions.get(target_vertex_id, "")
        if relationship.source_spdx_id in sbom.root_spdx_ids or source_vertex_id == submitting_repo_id:
            root_edge_targets[target_vertex_id] = version_range
            continue

        nested_edge_targets[(source_vertex_id, target_vertex_id)] = version_range

    nested_edges = [
        (source_vertex_id, target_vertex_id, nested_edge_targets[(source_vertex_id, target_vertex_id)])
        for source_vertex_id, target_vertex_id in sorted(nested_edge_targets)
    ]

    return root_edge_targets, nested_edges


async def _mark_submission_failed(
    session: AsyncSession,
    submission_id: int,
    error_detail: str,
) -> None:
    """
    Mark an existing submission row as failed.
    """

    await session.rollback()
    submission = await session.get(SbomSubmission, submission_id)
    if submission is None:
        logger.warning(f"SBOM submission missing while marking failed: submission_id={submission_id}")

        return

    submission.status = SubmissionStatus.failed
    submission.error_detail = error_detail[:4096]
    await session.commit()


async def _record_failed_validation(
    session: AsyncSession,
    repository: str,
    actor: str,
    content_hash_hex: str,
    artifact_path: str,
    error_detail: str,
) -> None:
    """
    Persist a failed submission row for a validation-time error.
    """

    failed_submission = SbomSubmission(
        repository_claim=repository,
        actor_claim=actor,
        sbom_content_hash=content_hash_hex,
        artifact_path=artifact_path,
        status=SubmissionStatus.failed,
        error_detail=error_detail[:4096],
    )
    session.add(failed_submission)
    await session.commit()


async def _persist_sbom_graph(
    session: AsyncSession,
    repository: str,
    actor: str,
    sbom: ParsedSbom,
) -> int:
    """
    Apply repo and dependency changes for one validated SBOM document.

    Returns:
        Number of dependency edges emitted from the submitting repo.
    """

    submitting_canonical_id = canonical_id_for_github_repo(repository)
    repo_display_name = repository.split("/")[-1]
    submitting_repo = await _upsert_repo(
        session,
        canonical_id=submitting_canonical_id,
        display_name=repo_display_name,
        latest_version="",
        repo_url=f"https://github.com/{repository}",
    )

    spdx_id_to_vertex_id, vertex_versions = await _upsert_sbom_vertices(
        session,
        sbom,
        submitting_canonical_id,
        submitting_repo,
    )
    root_edge_targets, nested_edges = _plan_sbom_edges(
        sbom,
        submitting_repo.id,
        spdx_id_to_vertex_id,
        vertex_versions,
    )

    await _replace_root_depends_on_edges(session, submitting_repo.id, root_edge_targets)
    await _upsert_depends_on_edges(session, nested_edges)

    logger.info(
        "SBOM graph applied: "
        f"repository={repository} actor={actor} packages={sbom.package_count} "
        f"root_edges={len(root_edge_targets)} nested_edges={len(nested_edges)}"
    )

    return len(root_edge_targets) + len(nested_edges)


async def parse_sbom_and_persist_graph(
    session: AsyncSession,
    submission_id: int,
    expected_status: SubmissionStatus = SubmissionStatus.pending,
) -> None:
    """
    Parse one stored SBOM artifact and persist its graph mutations.

    Missing submissions or rows that do not match ``expected_status`` are
    logged and ignored.
    """

    submission = await session.get(SbomSubmission, submission_id)
    if submission is None:
        logger.warning(f"SBOM submission not found: submission_id={submission_id}")

        return

    if submission.status != expected_status:
        logger.info(
            "Skipping SBOM submission with non-selected status: "
            f"submission_id={submission_id} status={submission.status.value} expected_status={expected_status.value}"
        )

        return

    try:
        raw_body = await read_artifact(submission.artifact_path)
        sbom = parse_and_validate_spdx(raw_body)
        await _persist_sbom_graph(session, submission.repository_claim, submission.actor_claim, sbom)
        submission.status = SubmissionStatus.processed
        submission.processed_at = dt.datetime.now(dt.UTC)
        submission.error_detail = None
        await session.commit()

    except FileNotFoundError as exc:
        logger.error(f"Stored SBOM artifact missing for submission_id={submission_id}")
        await _mark_submission_failed(session, submission_id, str(exc))
    except SpdxValidationError as exc:
        logger.error(f"Stored SBOM artifact became invalid for submission_id={submission_id}")
        await _mark_submission_failed(session, submission_id, str(exc))
    except Exception as exc:
        logger.exception(f"SBOM worker processing failed for submission_id={submission_id}")
        await _mark_submission_failed(session, submission_id, str(exc))


# ---------------------------------------------------------------------------
# Public API
# ---------------------------------------------------------------------------


class SbomAcceptedResponse(BaseModel):
    """Response body returned on successful SBOM submission (202 Accepted)."""

    message: str
    repository: str
    package_count: int


async def handle_sbom_submission(
    session: AsyncSession | None,
    raw_body: bytes,
    claims: dict[str, Any],
) -> SbomAcceptedResponse:
    """
    Orchestrate the request-thread portion of SBOM ingestion for one submission.

    When ``session`` is ``None`` (database not configured) the function falls
    back to the pre-A3 logging stub so that the endpoint remains functional
    in environments without a database (CI, quick local runs).

    Steps (with database):

    0.  Check for an existing pending or processed submission with the same
        repository and semantic hash.
    1.  Store the raw artifact on the filesystem (idempotent).
    2.  Parse and validate the SPDX 2.3 document.
    3a. On validation failure: commit a ``failed`` ``SbomSubmission`` row and
        re-raise ``SpdxValidationError`` so the router returns 422.
    3b. On success: commit a ``pending`` ``SbomSubmission`` row and immediately
        mark older pending submissions for the same repository ``skipped``.
    4.  Defer repository-level background processing to Procrastinate.
    5.  If the defer fails: mark the pending row ``failed`` and raise
        ``SbomQueueingError`` so the router returns 503.

    Duplicate submissions reference the original pending or processed row and
    do not add an artifact or enqueue processing. Superseded pending rows
    reference the newer submission that replaced them. Redirect submissions
    are terminal skips assigned by the worker and have no replacement link.

    Args:
        session: SQLAlchemy ``AsyncSession``, or ``None`` when the database is
            not configured.
        raw_body: Raw SPDX 2.3 bytes from the HTTP request body.
        claims: Decoded GitHub OIDC JWT claims.  Must contain ``repository``
            (``"owner/repo"``) and ``actor`` (GitHub username).

    Returns:
        ``dict`` with keys ``message``, ``repository``, and ``package_count``
        suitable for constructing the 202 Accepted response body.

    Raises:
        SpdxValidationError: If ``raw_body`` cannot be parsed as SPDX 2.3.
            The exception is raised after a ``failed`` audit row has been
            committed (when ``session`` is not ``None``).
        SbomQueueingError: If validation succeeded but background processing
            could not be deferred.
    """
    repository: str = claims["repository"]
    actor: str = claims["actor"]

    parsed_sbom: ParsedSbom | None = None
    spdx_error: SpdxValidationError | None = None
    artifact_payload = raw_body
    content_hash_hex = hashlib.sha256(raw_body).hexdigest()

    try:
        parsed_sbom = parse_and_validate_spdx(raw_body)
        artifact_payload = parsed_sbom.unwrapped_bytes
        content_hash_hex = parsed_sbom.semantic_hash
    except SpdxValidationError as exc:
        spdx_error = exc
        if exc.unwrapped_bytes is not None:
            artifact_payload = exc.unwrapped_bytes

    artifact_filename = f"sboms/{content_hash_hex}.spdx.json"

    # ------------------------------------------------------------------
    # Fallback: no database configured — log and return stub response
    # ------------------------------------------------------------------
    if session is None:
        if spdx_error is not None:
            raise spdx_error

        assert parsed_sbom is not None
        logger.info(
            f"SBOM submission received (no DB): repository={repository} actor={actor} packages={parsed_sbom.package_count}"
        )

        return SbomAcceptedResponse(
            message="queued",
            repository=repository,
            package_count=parsed_sbom.package_count,
        )

    if spdx_error is not None:
        artifact_path, _ = await store_artifact(artifact_payload, artifact_filename)
        try:
            await _record_failed_validation(
                session,
                repository=repository,
                actor=actor,
                content_hash_hex=content_hash_hex,
                artifact_path=artifact_path,
                error_detail=str(spdx_error),
            )
            logger.info(f"SBOM validation failed, recorded for triage: repository={repository} hash={content_hash_hex}")
        except Exception:
            logger.exception(f"Failed to record failed SBOM submission for {repository}")

        raise spdx_error

    assert parsed_sbom is not None

    # ------------------------------------------------------------------
    # Check existing: if we know this SBOM for this repository, record the submission, skip processing
    # ------------------------------------------------------------------
    existing_submission = await session.scalar(
        select(SbomSubmission)
        .where(SbomSubmission.sbom_content_hash == content_hash_hex)
        .where(SbomSubmission.repository_claim == repository)
        .where(SbomSubmission.status.in_([SubmissionStatus.pending, SubmissionStatus.processed]))
    )
    if existing_submission:
        original_submission_id = existing_submission.id

        # construct a modified not-yet-persisted submission
        make_transient(existing_submission)
        existing_submission.id = None  # type: ignore[assignment] # pyright: ignore[reportAttributeAccessIssue]
        existing_submission.actor_claim = actor
        existing_submission.submitted_at = None  # type: ignore[assignment] # pyright: ignore[reportAttributeAccessIssue]
        existing_submission.status = SubmissionStatus.skipped
        existing_submission.replaced_by_submission_id = original_submission_id
        existing_submission.processed_at = None
        existing_submission.error_detail = None
        # and commit it to the db
        session.add(existing_submission)
        await session.commit()

        return SbomAcceptedResponse(
            message="duplicate skipped",
            repository=repository,
            package_count=-1,
        )

    # ------------------------------------------------------------------
    # Store artifact — idempotent filesystem write, now always unwrapped SPDX JSON
    # ------------------------------------------------------------------
    artifact_path, _ = await store_artifact(artifact_payload, artifact_filename)

    # ------------------------------------------------------------------
    # Commit the pending submission row, then defer background processing
    # ------------------------------------------------------------------
    try:
        submission = SbomSubmission(
            repository_claim=repository,
            actor_claim=actor,
            sbom_content_hash=content_hash_hex,
            artifact_path=artifact_path,
            status=SubmissionStatus.pending,
        )
        session.add(submission)
        await session.flush()

        older_pending = (
            await session.scalars(
                select(SbomSubmission)
                .where(SbomSubmission.repository_claim == repository)
                .where(SbomSubmission.status == SubmissionStatus.pending)
                .where(SbomSubmission.id != submission.id)
                .order_by(SbomSubmission.submitted_at.asc(), SbomSubmission.id.asc())
            )
        ).all()
        for older_submission in older_pending:
            older_submission.status = SubmissionStatus.skipped
            older_submission.replaced_by_submission_id = submission.id

        await session.commit()
    except Exception as exc:
        await session.rollback()
        logger.exception(f"Failed to persist pending SBOM submission for {repository}")
        try:
            await _record_failed_validation(
                session,
                repository=repository,
                actor=actor,
                content_hash_hex=content_hash_hex,
                artifact_path=artifact_path,
                error_detail=str(exc),
            )
        except Exception:
            logger.exception(f"Failed to commit failure record for {repository}")
        raise

    try:
        enqueued = await defer_sbom_processing(repository, expected_status=SubmissionStatus.pending)
    except Exception as exc:
        await _mark_submission_failed(session, submission.id, str(exc))
        raise SbomQueueingError(f"Could not enqueue SBOM submission {submission.id}") from exc

    if not enqueued:
        logger.info(
            f"SBOM submission accepted behind existing repo-scoped lock: submission_id={submission.id} repository={repository}"
        )

    return SbomAcceptedResponse(
        message="queued",
        repository=repository,
        package_count=parsed_sbom.package_count,
    )
