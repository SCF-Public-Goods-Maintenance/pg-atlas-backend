"""
Repos router — list, detail, and dependency endpoints for repositories.

All endpoints are read-only and unauthenticated.  Repos use ``{canonical_id:path}``
path parameters because PURLs contain slashes (e.g. ``pkg:github/stellar/sdk``).

SPDX-FileCopyrightText: 2026 PG Atlas contributors
SPDX-License-Identifier: MPL-2.0
"""

from __future__ import annotations

import datetime as dt
from typing import Annotated, Any
from urllib.parse import quote

from fastapi import APIRouter, Depends, HTTPException, Query, status
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import InstrumentedAttribute, selectinload
from sqlalchemy.sql import Select

from pg_atlas.db_models.base import GithubDependentsRunStatus, RepoVertexType
from pg_atlas.db_models.contributed_to import ContributedTo
from pg_atlas.db_models.contributor import Contributor
from pg_atlas.db_models.depends_on import DependsOn
from pg_atlas.db_models.github_dependents_observation import (
    GithubDependentObservation,
    GithubDependentsCrawlRun,
)
from pg_atlas.db_models.repo_vertex import ExternalRepo, RedirectVertex, Repo, RepoVertex, forge_owner_lower
from pg_atlas.db_models.vertex_ops import POLY_LOAD
from pg_atlas.metrics.maintenance import MAINTENANCE_PROFILE_KEY
from pg_atlas.routers.common import DbSession, ForgeOwner, PaginationParams, error_responses, parse_sort_params
from pg_atlas.routers.models import (
    ContributorSummary,
    DepCounts,
    GithubDependentObservationItem,
    GithubDependentsResponse,
    GithubDependentsSummary,
    MaintenanceProfileResponse,
    PaginatedResponse,
    ProjectSummary,
    RepoContributorSummary,
    RepoDependency,
    RepoDetailResponse,
    RepoSummary,
)
from pg_atlas.routers.tags import Graph, Source

router = APIRouter()

# Whitelist of sortable fields for GET /repos.
_REPO_SORT_FIELDS: dict[str, InstrumentedAttribute[Any]] = {
    "display_name": Repo.display_name,
    "criticality_score": Repo.criticality_score,
    "pony_factor": Repo.pony_factor,
    "adoption_stars": Repo.adoption_stars,
    "adoption_forks": Repo.adoption_forks,
    "adoption_downloads": Repo.adoption_downloads,
    "latest_commit_date": Repo.latest_commit_date,
    "updated_at": Repo.updated_at,
}


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def filter_repos_by_forge_owner(base: Select[Repo], forge_owner: str | None) -> Select[Repo]:
    """Apply the exact, case-insensitive forge-owner filter to a repo query."""
    if forge_owner is None:
        return base

    return base.where(
        RepoVertex.vertex_type == RepoVertexType.repo,
        forge_owner_lower == func.lower(forge_owner),
    )


def _re_encode_purl(canonical_id: str) -> str:  # pyright: ignore[reportUnusedFunction]
    """
    Re-apply percent-encoding that Starlette strips from ``{path}`` params.

    PURL canonical IDs stored in the database retain percent-encoding from
    upstream sources (e.g. ``pkg:npm/%40tailwindcss/postcss``).  Starlette
    auto-decodes path parameters (``%40`` → ``@``), which breaks DB lookups.
    Re-encoding with ``safe="/:"`` restores the original form while keeping
    PURL structural separators intact.

    Maintainer note: I've removed the only callsite. If any ExternalRepo
    routes are added, they will need to use this simple trick.
    """
    return quote(canonical_id, safe="/:")


async def _get_repo_or_redirect(
    db: AsyncSession,
    canonical_id: str,
    *,
    subresource_suffix: str = "",
) -> Repo:
    """
    Fetch a Repo, redirect Repo aliases, or raise 404.

    Redirect targets are followed only when they resolve to a ``Repo``;
    redirects to ExternalRepos and missing targets return 404.  The optional
    suffix preserves the requested subresource in the redirect location.
    Canonical-ID matching is case-insensitive; returned URLs preserve the
    stored canonical-ID spelling.
    """
    result = await db.execute(
        select(RepoVertex).where(func.lower(RepoVertex.canonical_id) == canonical_id.lower()).options(POLY_LOAD)
    )
    vertex = result.scalar_one_or_none()

    if isinstance(vertex, RedirectVertex):
        target_result = await db.execute(select(RepoVertex).where(RepoVertex.id == vertex.target_vertex_id).options(POLY_LOAD))
        target = target_result.scalar_one_or_none()
        if isinstance(target, Repo):
            raise HTTPException(
                status_code=status.HTTP_307_TEMPORARY_REDIRECT,
                headers={"Location": f"/repos/{target.canonical_id}{subresource_suffix}"},
            )

    if vertex is None or not isinstance(vertex, Repo):
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Repo '{canonical_id}' not found.",
        )

    return vertex


async def _active_contributors_for_repo(db: AsyncSession, repo_id: int) -> tuple[int, int]:
    """
    Count active contributors for a repo in rolling 30d/90d windows.

    Window cutoffs are anchored to the global max ``ContributedTo.last_commit_date``
    (same freshness proxy as metadata), then filtered to the selected repo.
    """
    max_date_result = await db.execute(select(func.max(ContributedTo.last_commit_date)))
    last_updated = max_date_result.scalar_one_or_none()

    if last_updated is None:
        return 0, 0

    cutoff_30d = last_updated - dt.timedelta(days=30)
    cutoff_90d = last_updated - dt.timedelta(days=90)

    counts_result = await db.execute(
        select(
            select(func.count(func.distinct(ContributedTo.contributor_id)))
            .where(
                ContributedTo.repo_id == repo_id,
                ContributedTo.last_commit_date >= cutoff_30d,
            )
            .scalar_subquery()
            .label("active_contributors_30d"),
            select(func.count(func.distinct(ContributedTo.contributor_id)))
            .where(
                ContributedTo.repo_id == repo_id,
                ContributedTo.last_commit_date >= cutoff_90d,
            )
            .scalar_subquery()
            .label("active_contributors_90d"),
        )
    )
    counts_row = counts_result.one()

    return counts_row.active_contributors_30d, counts_row.active_contributors_90d


# ---------------------------------------------------------------------------
# Endpoints
# ---------------------------------------------------------------------------


@router.get(
    "/repos",
    response_model=PaginatedResponse[RepoSummary],
    responses=error_responses(),
    summary="List repos",
    tags=[Graph.repos, Source.github, Source.deps_dev],
)
async def list_repos(
    db: DbSession,
    pagination: Annotated[PaginationParams, Depends()],
    project_id: int | None = None,
    forge_owner: ForgeOwner = None,
    search: Annotated[str | None, Query(max_length=256)] = None,
    sort: Annotated[
        str | None,
        Query(
            max_length=512,
            description="Comma-separated field:direction pairs, e.g. 'adoption_stars:desc,display_name:asc'.",
        ),
    ] = None,
) -> PaginatedResponse[RepoSummary]:
    """
    Paginated list of in-ecosystem repos with optional filters and sorting.

    - **project_id**: filter to repos belonging to a specific project.
    - **forge_owner**: repositories owned by this account (exact, case-insensitive).
    - **search**: case-insensitive substring match on `display_name`.
    - **sort**: comma-separated `field:direction` pairs for server-side ordering.
    - Default order is `canonical_id` for deterministic pagination.
    """
    base = select(Repo)

    if project_id is not None:
        base = base.where(Repo.project_id == project_id)

    base = filter_repos_by_forge_owner(base, forge_owner)

    if search is not None:
        base = base.where(Repo.display_name.ilike(f"%{search}%"))

    count_result = await db.execute(select(func.count()).select_from(base.subquery()))
    total = count_result.scalar_one()

    order_clauses = parse_sort_params(sort, _REPO_SORT_FIELDS, Repo.canonical_id)

    rows_result = await db.execute(base.order_by(*order_clauses).limit(pagination.limit).offset(pagination.offset))
    repos = rows_result.scalars().all()

    return PaginatedResponse[RepoSummary](
        items=[RepoSummary.model_validate(r) for r in repos],
        total=total,
        limit=pagination.limit,
        offset=pagination.offset,
    )


# NOTE: depends-on and has-dependents routes are registered BEFORE the
# catch-all detail route because {canonical_id:path} is greedy and would
# otherwise swallow the /depends-on or /has-dependents suffix.


@router.get(
    "/repos/{canonical_id:path}/depends-on",
    response_model=list[RepoDependency],
    summary="Direct dependencies of a repo",
    responses=error_responses(http307="A redirect vertex redirects to the target repository.", http404="Repo was not found."),
    tags=[Graph.dependency_graph, Source.deps_dev, Source.pg_atlas],
)
async def get_repo_depends_on(
    canonical_id: str,
    db: DbSession,
) -> list[RepoDependency]:
    """
    List of direct dependencies (outgoing edges) for a given repo.

    Each entry includes the target vertex's canonical ID, display name,
    type (``repo`` or ``external-repo``), version range, and confidence level.
    """
    repo = await _get_repo_or_redirect(db, canonical_id, subresource_suffix="/depends-on")

    return await _dep_edges(db, repo.id, direction="outgoing")


@router.get(
    "/repos/{canonical_id:path}/has-dependents",
    response_model=list[RepoDependency],
    summary="Repos that depend on this repo",
    responses=error_responses(http307="A redirect vertex redirects to the target repository.", http404="Repo was not found."),
    tags=[Graph.dependency_graph, Source.deps_dev, Source.pg_atlas],
)
async def get_repo_has_dependents(
    canonical_id: str,
    db: DbSession,
) -> list[RepoDependency]:
    """
    List of direct dependents (incoming edges) for a given repo.

    Each entry includes the source vertex's canonical ID, display name,
    type, version range, and confidence level.
    """
    repo = await _get_repo_or_redirect(db, canonical_id, subresource_suffix="/has-dependents")

    return await _dep_edges(db, repo.id, direction="incoming")


@router.get(
    "/repos/{canonical_id:path}/github-dependents",
    response_model=GithubDependentsResponse,
    summary="Public GitHub dependents observed for a repo",
    responses=error_responses(http307="A redirect vertex redirects to the target repository.", http404="Repo was not found."),
    tags=[Source.pg_atlas],
)
async def get_repo_github_dependents(
    canonical_id: str,
    db: DbSession,
    pagination: Annotated[PaginationParams, Depends()],
) -> GithubDependentsResponse:
    """
    Active GitHub dependents observations plus freshness/completeness summary.

    Collection/audit data scraped from the public GitHub dependents page.
    Deliberately separate from the dependency-graph ``has-dependents``
    endpoint: observations are not ``DependsOn`` relationships and feed no
    metric. Retired observations are not exposed here.
    """
    repo = await _get_repo_or_redirect(db, canonical_id, subresource_suffix="/github-dependents")

    applied = (GithubDependentsRunStatus.complete, GithubDependentsRunStatus.partial)
    latest_attempt = await db.scalar(
        select(GithubDependentsCrawlRun)
        .where(GithubDependentsCrawlRun.source_repo_id == repo.id)
        .order_by(GithubDependentsCrawlRun.id.desc())
        .limit(1)
    )
    listing_run = await db.scalar(
        select(GithubDependentsCrawlRun)
        .where(
            GithubDependentsCrawlRun.source_repo_id == repo.id,
            GithubDependentsCrawlRun.status.in_(applied),
            GithubDependentsCrawlRun.listing_complete.is_(True),
        )
        .order_by(GithubDependentsCrawlRun.id.desc())
        .limit(1)
    )
    counts_run = await db.scalar(
        select(GithubDependentsCrawlRun)
        .where(
            GithubDependentsCrawlRun.source_repo_id == repo.id,
            GithubDependentsCrawlRun.status.in_(applied),
            GithubDependentsCrawlRun.counts_complete.is_(True),
        )
        .order_by(GithubDependentsCrawlRun.id.desc())
        .limit(1)
    )

    active = select(GithubDependentObservation).where(
        GithubDependentObservation.source_repo_id == repo.id,
        GithubDependentObservation.retired_at.is_(None),
    )
    total = (await db.execute(select(func.count()).select_from(active.subquery()))).scalar_one()

    # canonical_id lives on the JTI base table; Repo ids are repo_vertices ids.
    resolved_repo = RepoVertex.__table__.alias("resolved_repo")
    rows = (
        await db.execute(
            active.add_columns(resolved_repo.c.canonical_id)
            .outerjoin(resolved_repo, resolved_repo.c.id == GithubDependentObservation.resolved_repo_id)
            .order_by(GithubDependentObservation.dependent_key)
            .limit(pagination.limit)
            .offset(pagination.offset)
        )
    ).all()

    items = [
        GithubDependentObservationItem(
            dependent_canonical_id=obs.dependent_canonical_id,
            dependent_repo_url=obs.dependent_repo_url,
            observed_owner=obs.observed_owner,
            observed_repo_name=obs.observed_repo_name,
            resolved_repo_canonical_id=resolved_canonical_id,
            package_ids=obs.package_ids,
            first_seen_at=obs.first_seen_at,
            last_seen_at=obs.last_seen_at,
        )
        for obs, resolved_canonical_id in rows
    ]

    summary = GithubDependentsSummary(
        latest_attempt_at=latest_attempt.started_at if latest_attempt else None,
        latest_attempt_status=latest_attempt.status.value if latest_attempt else None,
        latest_attempt_listing_incomplete_reason=(latest_attempt.listing_incomplete_reason if latest_attempt else None),
        latest_attempt_counts_incomplete_reason=(latest_attempt.counts_incomplete_reason if latest_attempt else None),
        observations_as_of=listing_run.finished_at if listing_run else None,
        reported_counts_as_of=counts_run.finished_at if counts_run else None,
        repos_total_reported=counts_run.repos_total_reported if counts_run else None,
        packages_total_reported=counts_run.packages_total_reported if counts_run else None,
        packages_scanned=counts_run.packages_scanned if counts_run else None,
        active_observations=total,
    )

    return GithubDependentsResponse(
        summary=summary,
        observations=PaginatedResponse[GithubDependentObservationItem](
            items=items,
            total=total,
            limit=pagination.limit,
            offset=pagination.offset,
        ),
    )


@router.get(
    "/repos/{canonical_id:path}/maintenance-profile",
    response_model=MaintenanceProfileResponse,
    summary="Maintenance profile for a repo",
    responses=error_responses(
        http307="A redirect vertex redirects to the target repository.",
        http404="Repo or maintenance profile was not found.",
    ),
    tags=[Source.pg_atlas],
)
async def get_repo_maintenance_profile(
    canonical_id: str,
    db: DbSession,
) -> MaintenanceProfileResponse:
    """
    Per-signal maintenance values with coverage states and percentile ranks.

    Serves the profile written by the gated materializer. Every ranked value
    carries its coverage state and, when ranked, its percentile and pool
    size; the profile carries its as-of and the parameters it was computed
    under. 404 while no profile has been materialized for the repository.
    """
    repo = await _get_repo_or_redirect(db, canonical_id)

    metadata = repo.repo_metadata if isinstance(repo.repo_metadata, dict) else {}
    profile = metadata.get(MAINTENANCE_PROFILE_KEY)
    if not isinstance(profile, dict) or not profile:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="No maintenance profile has been materialized for this repository",
        )

    return MaintenanceProfileResponse.model_validate(profile)


@router.get(
    "/repos/{canonical_id:path}/contributors",
    response_model=PaginatedResponse[RepoContributorSummary],
    summary="Contributors for a repo",
    responses=error_responses(http307="A redirect vertex redirects to the target repository.", http404="Repo was not found."),
    tags=[Graph.repos, Graph.contributors, Graph.contributor_graph, Source.github],
)
async def get_repo_contributors(
    canonical_id: str,
    db: DbSession,
    pagination: Annotated[PaginationParams, Depends()],
    search: Annotated[str | None, Query(max_length=256)] = None,
) -> PaginatedResponse[RepoContributorSummary]:
    """Paginated contributors for one repo with commit-count and commit-date spans."""

    repo = await _get_repo_or_redirect(db, canonical_id, subresource_suffix="/contributors")

    base = (
        select(ContributedTo)
        .join(Contributor, Contributor.id == ContributedTo.contributor_id)
        .where(ContributedTo.repo_id == repo.id)
        .options(selectinload(ContributedTo.contributor))
    )
    if search is not None:
        base = base.where(Contributor.name.ilike(f"%{search}%"))

    total = (await db.execute(select(func.count()).select_from(base.subquery()))).scalar_one()
    edges = (
        (
            await db.execute(
                base.order_by(ContributedTo.number_of_commits.desc(), ContributedTo.contributor_id.asc())
                .limit(pagination.limit)
                .offset(pagination.offset)
            )
        )
        .scalars()
        .all()
    )

    return PaginatedResponse[RepoContributorSummary](
        items=[
            RepoContributorSummary(
                id=edge.contributor.id,
                name=edge.contributor.name,
                email_hash=str(edge.contributor.email_hash),
                number_of_commits=edge.number_of_commits,
                first_commit_date=edge.first_commit_date,
                last_commit_date=edge.last_commit_date,
            )
            for edge in edges
        ],
        total=total,
        limit=pagination.limit,
        offset=pagination.offset,
    )


@router.get(
    "/repos/{canonical_id:path}",
    response_model=RepoDetailResponse,
    summary="Repo detail",
    responses=error_responses(http307="A redirect vertex redirects to the target repository.", http404="Repo was not found."),
    tags=[Graph.repos, Source.github, Source.deps_dev, Source.pg_atlas],
)
async def get_repo(
    canonical_id: str,
    db: DbSession,
) -> RepoDetailResponse:
    """
    Full detail for a single repo including parent project, contributors,
    releases, and dependency counts.
    """
    repo = await _get_repo_or_redirect(db, canonical_id)
    active_30d, active_90d = await _active_contributors_for_repo(db, repo.id)

    # Dependency counts by direction and target vertex type.
    outgoing = await _dep_counts(db, repo.id, direction="outgoing")
    incoming = await _dep_counts(db, repo.id, direction="incoming")

    # Contributors via eager-loaded relationship.
    contributors = [ContributorSummary.model_validate(edge.contributor) for edge in repo.contributor_edges]

    # Parent project (eager-loaded).
    parent = ProjectSummary.model_validate(repo.project) if repo.project else None

    return RepoDetailResponse(
        canonical_id=repo.canonical_id,
        display_name=repo.display_name,
        visibility=repo.visibility,
        latest_version=repo.latest_version,
        latest_commit_date=repo.latest_commit_date,
        repo_url=repo.repo_url,
        project_id=repo.project_id,
        pony_factor=repo.pony_factor,
        criticality_score=repo.criticality_score,
        adoption_downloads=repo.adoption_downloads,
        adoption_stars=repo.adoption_stars,
        adoption_forks=repo.adoption_forks,
        updated_at=repo.updated_at,
        releases=repo.releases,
        parent_project=parent,
        contributors=contributors,
        outgoing_dep_counts=outgoing,
        incoming_dep_counts=incoming,
        active_contributors_30d=active_30d,
        active_contributors_90d=active_90d,
    )


# ---------------------------------------------------------------------------
# Internal query helpers
# ---------------------------------------------------------------------------


async def _dep_counts(db: AsyncSession, repo_id: int, *, direction: str) -> DepCounts:
    """
    Count dependency edges grouped by target vertex type.

    ``direction="outgoing"`` → this repo depends on …
    ``direction="incoming"`` → … depends on this repo
    """
    if direction == "outgoing":
        fk_col = DependsOn.in_vertex_id
        target_col = DependsOn.out_vertex_id
    else:
        fk_col = DependsOn.out_vertex_id
        target_col = DependsOn.in_vertex_id

    stmt = (
        select(RepoVertex.vertex_type, func.count().label("cnt"))
        .select_from(DependsOn)
        .join(RepoVertex, RepoVertex.id == target_col)
        .where(fk_col == repo_id)
        .group_by(RepoVertex.vertex_type)
    )
    result = await db.execute(stmt)
    counts = {row.vertex_type: row.cnt for row in result.all()}

    return DepCounts(
        repos=counts.get(RepoVertexType.repo, 0),
        external_repos=counts.get(RepoVertexType.external_repo, 0),
    )


async def _dep_edges(db: AsyncSession, repo_id: int, *, direction: str) -> list[RepoDependency]:
    """
    Fetch dependency edges with target vertex info for the edge list endpoints.
    """
    if direction == "outgoing":
        fk_col = DependsOn.in_vertex_id
    else:
        fk_col = DependsOn.out_vertex_id

    # Load edges with their related nodes, applying JTI polymorphic loading
    # so that Repo/ExternalRepo subtype columns (display_name) are available.
    stmt = (
        select(DependsOn)
        .where(fk_col == repo_id)
        .options(
            #: this omits RedirectVertex because it must not have edges.
            selectinload(DependsOn.out_node).selectin_polymorphic([Repo, ExternalRepo]),
            selectinload(DependsOn.in_node).selectin_polymorphic([Repo, ExternalRepo]),
        )
    )
    result = await db.execute(stmt)
    edges = result.scalars().all()

    deps: list[RepoDependency] = []
    for edge in edges:
        target: RepoVertex = edge.out_node if direction == "outgoing" else edge.in_node

        # Determine display_name depending on concrete type.
        if isinstance(target, Repo | ExternalRepo):
            display_name = target.display_name
        else:
            display_name = target.canonical_id

        deps.append(
            RepoDependency(
                canonical_id=target.canonical_id,
                display_name=display_name,
                vertex_type=RepoVertexType(target.vertex_type),
                version_range=edge.version_range,
                confidence=edge.confidence,
            )
        )

    return deps
