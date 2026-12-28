"""
Async SQLAlchemy upsert helpers for the A5 bootstrap pipeline.

These functions create or update ``Project``, ``Repo``, ``ExternalRepo``, and
``DependsOn`` rows from within Procrastinate tasks.  Each function opens its
own ``AsyncSession`` (via the shared session factory) and commits before
returning, so callers don't need to manage transactions.

Promotion logic: when a ``canonical_id`` that already exists as ``ExternalRepo``
needs to become a ``Repo`` (because the bootstrap crawler discovered it belongs
to an SCF project), ``promote_external_to_repo`` deletes the ``ExternalRepo``
child row and inserts a ``Repo`` child row that reuses the same
``repo_vertices.id`` PK.

SPDX-FileCopyrightText: 2026 PG Atlas contributors
SPDX-License-Identifier: MPL-2.0
"""

from __future__ import annotations

import datetime as dt
import logging
from collections.abc import Collection, Sequence
from typing import Any

from sqlalchemy import DateTime, String, and_, case, column, delete, func, literal, or_, select, update, values
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from pg_atlas.db_models.base import (
    ActivityStatus,
    EdgeConfidence,
    ProjectType,
    RedirectPredicate,
    RepoVertexType,
    Visibility,
)
from pg_atlas.db_models.contributed_to import ContributedTo
from pg_atlas.db_models.depends_on import DependsOn
from pg_atlas.db_models.project import Project
from pg_atlas.db_models.release import Release, merge_releases, sorted_releases_desc
from pg_atlas.db_models.repo_vertex import ExternalRepo, RedirectVertex, Repo, RepoVertex
from pg_atlas.db_models.session import get_session_factory
from pg_atlas.db_models.vertex_ops import get_vertex
from pg_atlas.db_models.vertex_ops import upsert_external_repo as _upsert_ext

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Session helper
# ---------------------------------------------------------------------------


async def _session() -> AsyncSession:
    """
    Open a new ``AsyncSession`` from the shared factory.

    Procrastinate tasks run outside FastAPI's dependency injection, so we
    access the session factory directly.
    """
    factory = get_session_factory()

    return factory()


# ---------------------------------------------------------------------------
# Project upsert
# ---------------------------------------------------------------------------


async def upsert_project(
    *,
    canonical_id: str,
    display_name: str,
    project_type: ProjectType,
    activity_status: ActivityStatus,
    git_owner_url: str | None = None,
    category: str | None = None,
    project_metadata: dict[str, Any] | None = None,
    pg_award: bool = False,
) -> int:
    """
    Insert or update a ``Project`` row and return its ``id``.

    On conflict (same ``canonical_id`` already present), the mutable columns
    are overwritten with the new values. ``pg_award`` is stored only when the
    row is inserted: the reconciliation (``reconcile_pg_award``) owns the flag
    on existing rows, so an update leaves it untouched.
    """
    session = await _session()

    try:
        result = await session.execute(select(Project).where(Project.canonical_id == canonical_id))
        project = result.scalar_one_or_none()

        if project is None:
            project = Project(
                canonical_id=canonical_id,
                display_name=display_name,
                project_type=project_type,
                activity_status=activity_status,
                git_owner_url=git_owner_url,
                category=category,
                project_metadata=project_metadata,
                pg_award=pg_award,
            )
            session.add(project)
        else:
            project.display_name = display_name
            # TODO: determine project_type based on `Project.has_published_packages()`
            project.project_type = project_type
            project.activity_status = activity_status
            if git_owner_url is not None:
                project.git_owner_url = git_owner_url
            if category is not None:
                project.category = category
            if project_metadata is not None:
                project.project_metadata = project_metadata

        await session.flush()
        project_id: int = project.id
        await session.commit()

        logger.info(f"Upserted Project {canonical_id} (id={project_id})")

        return project_id

    except Exception:
        await session.rollback()

        raise

    finally:
        await session.close()


# ---------------------------------------------------------------------------
# Project pg_award reconciliation
# ---------------------------------------------------------------------------


async def reconcile_pg_award_in_session(session: AsyncSession, pg_award_canonical_ids: Collection[str]) -> tuple[int, int]:
    """
    Set ``Project.pg_award`` to membership in ``pg_award_canonical_ids`` inside the caller's transaction.

    One select locks the rows whose stored flag differs from their target, in
    ascending ``id`` order (the ``Project`` lock order), and only those rows are
    updated, so a reconciliation without differences writes nothing. An empty
    set clears every flag. Does not commit. Returns
    ``(rows_set_true, rows_set_false)``.
    """

    is_pg_award = Project.canonical_id.in_(sorted(pg_award_canonical_ids))
    differing_rows = (
        await session.execute(
            select(Project.id, Project.pg_award).where(Project.pg_award != is_pg_award).order_by(Project.id).with_for_update()
        )
    ).all()

    if differing_rows:
        await session.execute(
            update(Project)
            .where(Project.id.in_([project_id for project_id, _ in differing_rows]))
            .values(pg_award=is_pg_award)
            .execution_options(synchronize_session=False)
        )

    rows_set_true = sum(1 for _, stored_pg_award in differing_rows if not stored_pg_award)

    return rows_set_true, len(differing_rows) - rows_set_true


async def reconcile_pg_award(pg_award_canonical_ids: Collection[str]) -> tuple[int, int]:
    """
    Run ``reconcile_pg_award_in_session`` in its own session and commit.

    Returns ``(rows_set_true, rows_set_false)``.
    """
    session = await _session()

    try:
        counts = await reconcile_pg_award_in_session(session, pg_award_canonical_ids)
        await session.commit()

        return counts

    except Exception:
        await session.rollback()

        raise

    finally:
        await session.close()


# ---------------------------------------------------------------------------
# Repo upsert
# ---------------------------------------------------------------------------


async def upsert_repo(
    *,
    canonical_id: str,
    display_name: str,
    latest_version: str,
    project_id: int | None = None,
    repo_url: str | None = None,
    latest_commit_date: dt.datetime | None = None,
    adoption_stars: int | None = None,
    adoption_forks: int | None = None,
    releases: list[Release] | None = None,
    repo_metadata: dict[str, Any] | None = None,
) -> int:
    """
    Insert or update a ``Repo`` vertex and return its ``id``.

    If a ``RepoVertex`` with the same ``canonical_id`` already exists as an
    ``ExternalRepo``, it is promoted to ``Repo`` via
    ``promote_external_to_repo``.

    ``latest_commit_date`` is written only when it is greater than the
    currently stored value (or the stored value is ``None``).  This
    ensures that the most recent date wins regardless of whether it was
    set by the bootstrap crawler (``pushed_at``) or the gitlog parser.
    """
    session = await _session()

    try:
        vertex = await get_vertex(session, canonical_id)

        if isinstance(vertex, RedirectVertex):
            raise ValueError(f"RedirectVertex {canonical_id} -> {vertex.target_vertex_id} cannot be reinstated automatically.")

        if isinstance(vertex, ExternalRepo):
            merged_releases = merge_releases(vertex.releases, releases)

            repo_id = await _promote_external_to_repo(
                session,
                vertex_id=vertex.id,
                display_name=display_name,
                latest_version=latest_version,
                project_id=project_id,
                repo_url=repo_url,
                latest_commit_date=latest_commit_date,
                adoption_stars=adoption_stars,
                adoption_forks=adoption_forks,
                releases=merged_releases,
                repo_metadata=repo_metadata,
            )
            await session.commit()

            return repo_id

        if isinstance(vertex, Repo):
            # Already a Repo — update mutable columns.
            vertex.display_name = display_name
            if latest_version:
                vertex.latest_version = latest_version
            if project_id is not None:
                vertex.project_id = project_id
            if repo_url is not None:
                vertex.repo_url = repo_url
            if adoption_stars is not None:
                vertex.adoption_stars = adoption_stars
            # invariant: `repo.latest_commit_date` is monotonically increasing
            if latest_commit_date is not None and (
                vertex.latest_commit_date is None or latest_commit_date > vertex.latest_commit_date
            ):
                vertex.latest_commit_date = latest_commit_date
            if adoption_forks is not None:
                vertex.adoption_forks = adoption_forks
            if releases is not None:
                vertex.releases = merge_releases(vertex.releases, releases)
            if repo_metadata is not None:
                vertex.repo_metadata = repo_metadata

            await session.flush()
            repo_id = vertex.id
            await session.commit()

            return repo_id

        # New vertex — insert.
        sorted_releases = sorted_releases_desc(releases or [])
        repo = Repo(
            canonical_id=canonical_id,
            display_name=display_name,
            visibility=Visibility.public,
            latest_version=latest_version,
            project_id=project_id,
            repo_url=repo_url,
            latest_commit_date=latest_commit_date,
            adoption_stars=adoption_stars,
            adoption_forks=adoption_forks,
            releases=sorted_releases,
            repo_metadata=repo_metadata,
        )
        session.add(repo)
        await session.flush()
        repo_id = repo.id
        await session.commit()

        logger.info(f"Upserted Repo {canonical_id} (id={repo_id})")

        return repo_id

    except Exception:
        await session.rollback()

        raise

    finally:
        await session.close()


# ---------------------------------------------------------------------------
# Repo pushed_at (shared by the bootstrap crawl and the maintenance collector)
# ---------------------------------------------------------------------------


async def record_pushed_at(
    session: AsyncSession,
    repo_id: int,
    pushed_at: dt.datetime | None,
    observed_at: dt.datetime | None,
) -> bool:
    """
    Record one observation of a repo's GitHub ``pushed_at`` inside the caller's transaction.

    ``Repo.pushed_at`` only moves forward, and ``Repo.pushed_at_observed_at``
    is the time the stored value was observed. One conditional ``UPDATE``
    compares on the database side, so concurrent writers (bootstrap crawl,
    maintenance collector) cannot regress the column between a read and a
    write:

    - stored ``pushed_at`` is NULL or earlier than the incoming value: both
      columns take the incoming observation;
    - stored ``pushed_at`` equals the incoming value and the incoming
      observation is later (or none is stored): the observation time advances
      to the incoming one;
    - otherwise nothing changes.

    An incoming ``pushed_at`` or ``observed_at`` that is ``None`` or naive
    writes nothing and logs a warning: an observation without an absolute
    time cannot be ordered. Returns whether the row changed.
    """

    if pushed_at is None or observed_at is None or pushed_at.utcoffset() is None or observed_at.utcoffset() is None:
        logger.warning(
            f"record_pushed_at: repo_id={repo_id} not written, pushed_at and observed_at must both be "
            f"timezone-aware: pushed_at={pushed_at!r} observed_at={observed_at!r}"
        )

        return False

    incoming_pushed_at = literal(pushed_at, type_=DateTime(timezone=True))
    incoming_observed_at = literal(observed_at, type_=DateTime(timezone=True))
    advances = or_(Repo.pushed_at.is_(None), Repo.pushed_at < incoming_pushed_at)
    confirms_later = and_(
        Repo.pushed_at == incoming_pushed_at,
        or_(Repo.pushed_at_observed_at.is_(None), Repo.pushed_at_observed_at < incoming_observed_at),
    )

    result = await session.execute(
        update(Repo)
        .where(Repo.id == repo_id)
        .where(or_(advances, confirms_later))
        .values(
            pushed_at=case((advances, incoming_pushed_at), else_=Repo.pushed_at),
            pushed_at_observed_at=incoming_observed_at,
        )
        .execution_options(synchronize_session=False)
    )
    rowcount_obj = getattr(result, "rowcount", 0)

    return isinstance(rowcount_obj, int) and rowcount_obj > 0


async def persist_pushed_at(repo_id: int, pushed_at: dt.datetime | None, observed_at: dt.datetime | None) -> bool:
    """
    Run ``record_pushed_at`` in its own session and commit.

    For callers without a session of their own (``crawl_github_repo``).
    Returns whether the row changed.
    """
    session = await _session()

    try:
        changed = await record_pushed_at(session, repo_id, pushed_at, observed_at)
        await session.commit()

        return changed

    except Exception:
        await session.rollback()

        raise

    finally:
        await session.close()


# ---------------------------------------------------------------------------
# ExternalRepo upsert
# ---------------------------------------------------------------------------


async def upsert_external_repo(
    session: AsyncSession,
    *,
    canonical_id: str,
    display_name: str,
    latest_version: str,
    repo_url: str | None = None,
) -> int:
    """
    Insert an ``ExternalRepo`` vertex or update it if it already exists.
    """
    try:
        vertex = await _upsert_ext(
            session,
            canonical_id=canonical_id,
            display_name=display_name,
            latest_version=latest_version,
            repo_url=repo_url,
        )
        vertex_id: int = vertex.id
        return vertex_id

    except ValueError as exc:
        logger.warning(exc)
        raise


# ---------------------------------------------------------------------------
# Promotion: ExternalRepo → Repo
# ---------------------------------------------------------------------------


async def _promote_external_to_repo(
    session: AsyncSession,
    *,
    vertex_id: int,
    display_name: str,
    latest_version: str,
    project_id: int | None,
    repo_url: str | None,
    latest_commit_date: dt.datetime | None,
    adoption_stars: int | None,
    adoption_forks: int | None,
    releases: list[Release] | None,
    repo_metadata: dict[str, Any] | None,
) -> int:
    """
    Promote an ``ExternalRepo`` child row to a ``Repo`` child row.

    Keeps the same ``repo_vertices.id`` PK (and thus all existing
    ``DependsOn`` edges) intact.  Operates within the caller's session /
    transaction.

    Steps:
        1. Delete the ``external_repos`` child row.
        2. Update the discriminator on ``repo_vertices`` to ``repo``.
        3. Insert a ``repos`` child row with the same PK.
    """
    from pg_atlas.db_models.base import RepoVertexType

    # Delete ExternalRepo child row.
    await session.execute(
        delete(ExternalRepo.__table__).where(ExternalRepo.__table__.c.id == vertex_id)  # type: ignore[arg-type]
    )

    # Update discriminator on the base table.
    await session.execute(
        update(RepoVertex.__table__)  # type: ignore[arg-type]
        .where(RepoVertex.__table__.c.id == vertex_id)
        .values(
            vertex_type=RepoVertexType.repo.value,
        )
    )

    # Insert Repo child row using Core (bypasses dataclass __init__ ordering).
    await session.execute(
        Repo.__table__.insert().values(  # type: ignore[attr-defined]
            id=vertex_id,
            display_name=display_name,
            visibility=Visibility.public.value,
            latest_version=latest_version,
            project_id=project_id,
            repo_url=repo_url,
            latest_commit_date=latest_commit_date,
            adoption_stars=adoption_stars,
            adoption_forks=adoption_forks,
            releases=releases,
            metadata=repo_metadata,
        )
    )
    await session.flush()

    logger.info(f"Promoted ExternalRepo -> Repo (vertex_id={vertex_id})")

    return vertex_id


# ---------------------------------------------------------------------------
# Demote Repo to RedirectVertex
# ---------------------------------------------------------------------------


async def demote_repo_to_redirect(
    session: AsyncSession,
    *,
    repo_id: int,
    target_vertex_id: int,
    predicate: RedirectPredicate,
) -> None:
    """Atomically demote a Repo vertex to a RedirectVertex pointing to target_vertex_id."""
    if repo_id == target_vertex_id:
        raise ValueError("A vertex cannot redirect to itself")

    repo_vertex = (
        await session.execute(select(RepoVertex).where(RepoVertex.id == repo_id).with_for_update())
    ).scalar_one_or_none()
    if repo_vertex is None:
        raise ValueError(f"Repo vertex {repo_id} does not exist")

    target_vertex = (
        await session.execute(select(RepoVertex).where(RepoVertex.id == target_vertex_id).with_for_update())
    ).scalar_one_or_none()
    if target_vertex is None or isinstance(target_vertex, RedirectVertex):
        raise ValueError(f"Target vertex {target_vertex_id} does not exist or is a redirect")

    dependency_table = DependsOn.metadata.tables[DependsOn.__tablename__]
    repo_table = Repo.metadata.tables[Repo.__tablename__]
    base_table = RepoVertex.metadata.tables[RepoVertex.__tablename__]
    redirect_table = RedirectVertex.metadata.tables[RedirectVertex.__tablename__]

    if isinstance(repo_vertex, RedirectVertex):
        await session.execute(
            update(redirect_table)
            .where(redirect_table.c.id == repo_id)
            .values(target_vertex_id=target_vertex_id, predicate=predicate)
        )
        await session.execute(
            delete(dependency_table).where(
                or_(
                    dependency_table.c.in_vertex_id == repo_id,
                    dependency_table.c.out_vertex_id == repo_id,
                )
            )
        )
        await session.flush()

        return

    if not isinstance(repo_vertex, Repo):
        raise ValueError(f"Vertex {repo_id} is not a Repo")

    await session.execute(delete(ContributedTo).where(ContributedTo.repo_id == repo_id))

    # Remove direct pairs that would become self-loops after endpoint replacement.
    await session.execute(
        delete(dependency_table).where(
            or_(
                and_(dependency_table.c.in_vertex_id == repo_id, dependency_table.c.out_vertex_id == target_vertex_id),
                and_(dependency_table.c.in_vertex_id == target_vertex_id, dependency_table.c.out_vertex_id == repo_id),
            )
        )
    )

    # Preserve verified evidence when another vertex already depends on the target.
    incoming_alias = dependency_table.alias("incoming_fork_edge")
    await session.execute(
        update(dependency_table)
        .where(
            dependency_table.c.out_vertex_id == target_vertex_id,
            dependency_table.c.confidence != EdgeConfidence.verified_sbom,
            incoming_alias.c.out_vertex_id == repo_id,
            incoming_alias.c.in_vertex_id == dependency_table.c.in_vertex_id,
            incoming_alias.c.confidence == EdgeConfidence.verified_sbom,
        )
        .values(
            confidence=EdgeConfidence.verified_sbom,
            version_range=incoming_alias.c.version_range,
        )
    )
    incoming_conflicts = select(dependency_table.c.in_vertex_id).where(
        dependency_table.c.out_vertex_id == repo_id,
        dependency_table.c.in_vertex_id.in_(
            select(dependency_table.c.in_vertex_id).where(dependency_table.c.out_vertex_id == target_vertex_id)
        ),
    )
    await session.execute(
        delete(dependency_table).where(
            dependency_table.c.out_vertex_id == repo_id,
            dependency_table.c.in_vertex_id.in_(select(incoming_conflicts.subquery().c.in_vertex_id)),
        )
    )
    await session.execute(
        update(dependency_table).where(dependency_table.c.out_vertex_id == repo_id).values(out_vertex_id=target_vertex_id)
    )

    # Preserve verified evidence when the target already depends on the same vertex.
    outgoing_alias = dependency_table.alias("outgoing_fork_edge")
    await session.execute(
        update(dependency_table)
        .where(
            dependency_table.c.in_vertex_id == target_vertex_id,
            dependency_table.c.confidence != EdgeConfidence.verified_sbom,
            outgoing_alias.c.in_vertex_id == repo_id,
            outgoing_alias.c.out_vertex_id == dependency_table.c.out_vertex_id,
            outgoing_alias.c.confidence == EdgeConfidence.verified_sbom,
        )
        .values(
            confidence=EdgeConfidence.verified_sbom,
            version_range=outgoing_alias.c.version_range,
        )
    )
    outgoing_conflicts = select(dependency_table.c.out_vertex_id).where(
        dependency_table.c.in_vertex_id == repo_id,
        dependency_table.c.out_vertex_id.in_(
            select(dependency_table.c.out_vertex_id).where(dependency_table.c.in_vertex_id == target_vertex_id)
        ),
    )
    await session.execute(
        delete(dependency_table).where(
            dependency_table.c.in_vertex_id == repo_id,
            dependency_table.c.out_vertex_id.in_(select(outgoing_conflicts.subquery().c.out_vertex_id)),
        )
    )
    await session.execute(
        update(dependency_table).where(dependency_table.c.in_vertex_id == repo_id).values(in_vertex_id=target_vertex_id)
    )

    await session.execute(delete(dependency_table).where(dependency_table.c.in_vertex_id == dependency_table.c.out_vertex_id))
    await session.execute(
        update(redirect_table).where(redirect_table.c.target_vertex_id == repo_id).values(target_vertex_id=target_vertex_id)
    )

    await session.execute(delete(repo_table).where(repo_table.c.id == repo_id))
    await session.execute(
        update(base_table).where(base_table.c.id == repo_id).values(vertex_type=RepoVertexType.redirect.value)
    )
    await session.execute(
        redirect_table.insert().values(
            id=repo_id,
            target_vertex_id=target_vertex_id,
            predicate=predicate,
        )
    )
    await session.flush()


# ---------------------------------------------------------------------------
# Absorb ExternalRepo into existing Repo
# ---------------------------------------------------------------------------


async def absorb_external_repo(external_canonical_id: str, target_vertex_id: int) -> bool:
    """
    Merge an ``ExternalRepo`` into an existing ``Repo`` by re-pointing edges.

    When a package PURL (e.g. ``pkg:cargo/soroban-wasmi``) was previously
    crawled as an ``ExternalRepo`` and we later discover it belongs to a
    GitHub repo already tracked as a ``Repo``, this function:

    1. Looks up the ``ExternalRepo`` by *external_canonical_id*.
    2. Deletes self-loop edges that would result from the merge.
    3. When the conflicting ``ExternalRepo`` edge is verified-sbom and the
       target edge is not, upgrades the target edge to verified-sbom with the
       ``ExternalRepo`` edge's version range; a verified target edge keeps its
       values. Then deletes the conflicting ``ExternalRepo`` edges (composite
       PK ``(in_vertex_id, out_vertex_id)`` enforces uniqueness).
    4. Re-points all remaining ``depends_on`` edges from the old vertex to
       *target_vertex_id*.
    5. Deletes the ``ExternalRepo`` child row and ``RepoVertex`` base row.

    Returns ``True`` if an ``ExternalRepo`` was found and absorbed,
    ``False`` if no vertex with *external_canonical_id* exists.

    All operations happen within a single transaction via SQLAlchemy Core.
    """
    session = await _session()
    dep = DependsOn.metadata.tables[DependsOn.__tablename__]
    external_dep = dep.alias("external_dep")
    ext_table = ExternalRepo.metadata.tables[ExternalRepo.__tablename__]
    base_table = RepoVertex.metadata.tables[RepoVertex.__tablename__]

    try:
        # Look up ExternalRepo.
        vertex = await get_vertex(session, external_canonical_id)

        if vertex is None:
            return False

        if not isinstance(vertex, ExternalRepo):
            logger.debug(
                f"absorb_external_repo: {external_canonical_id} is a {type(vertex).__name__}, not ExternalRepo — skip"
            )

            return False

        ext_id = vertex.id

        if ext_id == target_vertex_id:
            logger.warning(f"absorb_external_repo: ext_id == target_vertex_id ({ext_id}) — skip")

            return False

        # Delete self-loops that would result from the merge.
        await session.execute(
            delete(dep).where(
                dep.c.in_vertex_id == target_vertex_id,
                dep.c.out_vertex_id == ext_id,
            )
        )
        await session.execute(
            delete(dep).where(
                dep.c.in_vertex_id == ext_id,
                dep.c.out_vertex_id == target_vertex_id,
            )
        )

        # Preserve verified evidence, then delete conflicts (out_vertex_id direction):
        # edges where something depends on ext_id, but already depends on target.
        await session.execute(
            update(dep)
            .where(
                dep.c.out_vertex_id == target_vertex_id,
                dep.c.confidence != EdgeConfidence.verified_sbom,
                external_dep.c.out_vertex_id == ext_id,
                external_dep.c.in_vertex_id == dep.c.in_vertex_id,
                external_dep.c.confidence == EdgeConfidence.verified_sbom,
            )
            .values(confidence=EdgeConfidence.verified_sbom, version_range=external_dep.c.version_range)
        )
        conflict_out = select(dep.c.in_vertex_id, dep.c.out_vertex_id).where(
            dep.c.out_vertex_id == ext_id,
            dep.c.in_vertex_id.in_(select(dep.c.in_vertex_id).where(dep.c.out_vertex_id == target_vertex_id)),
        )
        await session.execute(
            delete(dep).where(
                dep.c.out_vertex_id == ext_id,
                dep.c.in_vertex_id.in_(select(conflict_out.subquery().c.in_vertex_id)),
            )
        )

        # Re-point remaining out_vertex_id edges.
        await session.execute(dep.update().where(dep.c.out_vertex_id == ext_id).values(out_vertex_id=target_vertex_id))

        # Preserve verified evidence, then delete conflicts (in_vertex_id direction):
        # edges where ext_id depends on something, but target already depends on it.
        await session.execute(
            update(dep)
            .where(
                dep.c.in_vertex_id == target_vertex_id,
                dep.c.confidence != EdgeConfidence.verified_sbom,
                external_dep.c.in_vertex_id == ext_id,
                external_dep.c.out_vertex_id == dep.c.out_vertex_id,
                external_dep.c.confidence == EdgeConfidence.verified_sbom,
            )
            .values(confidence=EdgeConfidence.verified_sbom, version_range=external_dep.c.version_range)
        )
        conflict_in = select(dep.c.in_vertex_id, dep.c.out_vertex_id).where(
            dep.c.in_vertex_id == ext_id,
            dep.c.out_vertex_id.in_(select(dep.c.out_vertex_id).where(dep.c.in_vertex_id == target_vertex_id)),
        )
        await session.execute(
            delete(dep).where(
                dep.c.in_vertex_id == ext_id,
                dep.c.out_vertex_id.in_(select(conflict_in.subquery().c.out_vertex_id)),
            )
        )

        # Re-point remaining in_vertex_id edges.
        await session.execute(dep.update().where(dep.c.in_vertex_id == ext_id).values(in_vertex_id=target_vertex_id))

        # Delete ExternalRepo child row, then RepoVertex base row.
        await session.execute(delete(ext_table).where(ext_table.c.id == ext_id))
        await session.execute(delete(base_table).where(base_table.c.id == ext_id))

        await session.commit()

        logger.info(f"Absorbed ExternalRepo {external_canonical_id} (id={ext_id}) into Repo (id={target_vertex_id})")

        return True

    except Exception:
        await session.rollback()

        raise

    finally:
        await session.close()


# ---------------------------------------------------------------------------
# Release-PURL lookup
# ---------------------------------------------------------------------------


async def find_repos_by_release_purls(
    purls: Sequence[str],
    *,
    session: AsyncSession | None = None,
) -> dict[str, tuple[int, str, int | None]]:
    """
    Find Repos whose releases contain any requested PURL in one database query.

    Returns a PURL-to-Repo mapping and warns when multiple Repos match a PURL.
    If a session is supplied, it is used without being closed.
    """
    if not purls:
        return {}

    owns_session = session is None
    if session is None:
        session = await _session()

    try:
        from sqlalchemy.dialects.postgresql import JSONB as PG_JSONB

        # Keep VALUES unique so repeated inputs cannot duplicate Repo matches or warnings.
        requested_purls = tuple(dict.fromkeys(purls))
        purl_lookup = values(
            column("purl", String()),
            column("pattern", PG_JSONB),
            name="requested_purls",
        ).data([(purl, [{"purl": purl}]) for purl in requested_purls])
        statement = (
            select(purl_lookup.c.purl, Repo.id, Repo.canonical_id, Repo.project_id)
            .select_from(purl_lookup.join(Repo, Repo.releases.op("@>")(purl_lookup.c.pattern)))
            .order_by(Repo.id, purl_lookup.c.purl)
        )
        result = await session.execute(statement)
        matches: dict[str, list[tuple[int, str, int | None]]] = {}

        for purl, repo_id, canonical_id, project_id in result:
            matches.setdefault(purl, []).append((repo_id, canonical_id, project_id))

        resolved: dict[str, tuple[int, str, int | None]] = {}
        for purl in requested_purls:
            purl_matches = matches.get(purl, [])
            if not purl_matches:
                continue

            if len(purl_matches) > 1:
                logger.warning(f"find_repo_by_release_purl: multiple Repos match purl={purl}, using first")

            resolved[purl] = purl_matches[0]

        return resolved

    finally:
        if owns_session:
            await session.close()


async def find_repo_by_release_purl(
    purl: str,
    *,
    session: AsyncSession | None = None,
) -> tuple[int, str, int | None] | None:
    """
    Find a ``Repo`` whose ``releases`` JSONB contains a matching PURL.

    Returns ``(vertex_id, canonical_id, project_id)`` or ``None``.

    Uses PostgreSQL JSONB containment (``@>``) which is GIN-indexable with
    ``jsonb_path_ops``.
    If a session is supplied, it is used without being closed.
    """
    matches = await find_repos_by_release_purls([purl], session=session)

    return matches.get(purl)


# ---------------------------------------------------------------------------
# DependsOn edge upsert
# ---------------------------------------------------------------------------


async def upsert_depends_on(
    session: AsyncSession,
    *,
    in_vertex_id: int,
    out_vertex_id: int,
    version_range: str | None = None,
    confidence: EdgeConfidence = EdgeConfidence.inferred_shadow,
    sbom_coverage_checked: bool = False,
) -> bool:
    """
    Insert a ``DependsOn`` edge atomically.

    On conflict, updates mutable fields while preserving stronger confidence.
    Inferred edges are suppressed for covered root repositories unless the caller
    already checked and provided ``sbom_coverage_checked=True``.
    Returns ``True`` when a row is inserted or updated, ``False`` for no-op.
    """
    if confidence is EdgeConfidence.inferred_shadow and not sbom_coverage_checked:
        from pg_atlas.ingestion.sbom_coverage import get_root_sbom_coverage

        covered_repo_ids = await get_root_sbom_coverage(session, {in_vertex_id})
        if in_vertex_id in covered_repo_ids:
            return False

    stmt = insert(DependsOn).values(
        in_vertex_id=in_vertex_id,
        out_vertex_id=out_vertex_id,
        version_range=version_range,
        confidence=confidence,
    )
    upsert_stmt = stmt.on_conflict_do_update(
        index_elements=[DependsOn.in_vertex_id, DependsOn.out_vertex_id],
        set_={
            "version_range": case(
                (stmt.excluded.version_range.is_not(None), stmt.excluded.version_range),
                else_=DependsOn.version_range,
            ),
            "confidence": case(
                (DependsOn.confidence == EdgeConfidence.verified_sbom, DependsOn.confidence),
                else_=stmt.excluded.confidence,
            ),
        },
        where=or_(
            DependsOn.version_range.is_distinct_from(stmt.excluded.version_range),
            and_(
                DependsOn.confidence != EdgeConfidence.verified_sbom,
                DependsOn.confidence != stmt.excluded.confidence,
            ),
        ),
    )
    result = await session.execute(upsert_stmt)
    rowcount_obj = getattr(result, "rowcount", 0)
    rowcount = rowcount_obj if isinstance(rowcount_obj, int) else 0

    return rowcount > 0


# ---------------------------------------------------------------------------
# Associate repos with a project
# ---------------------------------------------------------------------------


async def clear_project_repo_associations(project_id: int, keep_canonical_ids: Collection[str]) -> None:
    """Clear this project's association from repos not in the current keep-set."""
    session = await _session()

    try:
        await session.execute(
            update(Repo)
            .where(
                Repo.id == RepoVertex.id,
                Repo.project_id == project_id,
                func.lower(RepoVertex.canonical_id).not_in([canonical_id.lower() for canonical_id in keep_canonical_ids]),
            )
            .values(project_id=None)
        )
        await session.commit()
    except Exception:
        await session.rollback()
        raise
    finally:
        await session.close()


async def associate_repos_with_project(repo_canonical_ids: Sequence[str], project_id: int) -> None:
    """Set ``project_id`` on all ``Repo`` rows matching the canonical IDs."""
    if not repo_canonical_ids:
        return

    session = await _session()
    try:
        await session.execute(
            update(Repo)
            .where(
                Repo.id == RepoVertex.id,
                func.lower(RepoVertex.canonical_id).in_([canonical_id.lower() for canonical_id in repo_canonical_ids]),
            )
            .values(project_id=project_id)
        )
        await session.commit()
    except Exception:
        await session.rollback()
        raise
    finally:
        await session.close()
