"""
DB integration tests for upserts.absorb_external_repo, find_repo_by_release_purl,
and the monotonic ``pushed_at`` writer.

Require a live PostgreSQL instance configured via ``PG_ATLAS_DATABASE_URL``.
Automatically skipped when the variable is absent.

SPDX-FileCopyrightText: 2026 PG Atlas contributors
SPDX-License-Identifier: MPL-2.0
"""

from __future__ import annotations

import asyncio
import datetime as dt
import uuid
from collections.abc import AsyncGenerator
from unittest.mock import patch
from uuid import uuid4

import pytest
from sqlalchemy import or_, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool

from pg_atlas.db_models.base import (
    ActivityStatus,
    EdgeConfidence,
    ProjectType,
    RedirectPredicate,
    SubmissionStatus,
    Visibility,
)
from pg_atlas.db_models.contributed_to import ContributedTo
from pg_atlas.db_models.contributor import Contributor
from pg_atlas.db_models.depends_on import DependsOn
from pg_atlas.db_models.project import Project
from pg_atlas.db_models.release import Release
from pg_atlas.db_models.repo_vertex import ExternalRepo, RedirectVertex, Repo, RepoVertex
from pg_atlas.db_models.sbom_submission import SbomSubmission
from pg_atlas.db_models.vertex_ops import get_vertex
from pg_atlas.procrastinate.upserts import (
    absorb_external_repo,
    associate_repos_with_project,
    clear_project_repo_associations,
    demote_repo_to_redirect,
    find_repo_by_release_purl,
    upsert_depends_on,
    upsert_project,
)
from tests.conftest import get_test_database_url
from tests.db_cleanup import SBOM_DB_TABLE_SPECS, capture_snapshot, cleanup_created_rows

_DB_AVAILABLE = bool(get_test_database_url())


@pytest.fixture
async def upsert_test_env() -> AsyncGenerator[tuple[async_sessionmaker[AsyncSession], AsyncSession]]:
    """
    Provide a session factory for upserts and a separate session for assertions.

    The fixture patches nothing: each test patches the yielded factory into
    ``pg_atlas.procrastinate.upserts.get_session_factory`` itself, so the upsert
    functions create their own sessions (with normal commit/close lifecycle).
    The assertion session serves test setup and verification. Rows created in
    the tables of ``SBOM_DB_TABLE_SPECS`` are removed afterwards.
    """
    database_url = get_test_database_url()
    if not database_url:
        pytest.skip("No database configured")

    engine = create_async_engine(database_url, poolclass=NullPool)
    factory = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)

    assert_session = factory()
    snapshot = await capture_snapshot(assert_session, SBOM_DB_TABLE_SPECS)

    try:
        yield factory, assert_session

    finally:
        await cleanup_created_rows(assert_session, SBOM_DB_TABLE_SPECS, snapshot)
        await assert_session.close()
        await engine.dispose()


# ---------------------------------------------------------------------------
# absorb_external_repo
# ---------------------------------------------------------------------------


@pytest.mark.skipif(not _DB_AVAILABLE, reason="No database configured")
async def test_absorb_external_repo_no_match(
    upsert_test_env: tuple[async_sessionmaker[AsyncSession], AsyncSession],
) -> None:
    """absorb_external_repo returns False when no ExternalRepo exists."""
    factory, session = upsert_test_env

    repo = Repo(
        canonical_id="pkg:github/test-org/test-repo-absorb-noop",
        display_name="test-repo",
        visibility=Visibility.public,
        latest_version="1.0.0",
    )
    session.add(repo)
    await session.commit()
    await session.refresh(repo)

    with patch("pg_atlas.procrastinate.upserts.get_session_factory", return_value=factory):
        result = await absorb_external_repo("pkg:cargo/nonexistent-pkg-xyzzy", repo.id)

    assert result is False


@pytest.mark.skipif(not _DB_AVAILABLE, reason="No database configured")
async def test_absorb_external_repo_repoints_edges(
    upsert_test_env: tuple[async_sessionmaker[AsyncSession], AsyncSession],
) -> None:
    """absorb_external_repo re-points edges and deletes the ExternalRepo."""
    factory, session = upsert_test_env

    repo = Repo(
        canonical_id="pkg:github/test-org/test-repo-absorb-ok",
        display_name="test-repo",
        visibility=Visibility.public,
        latest_version="1.0.0",
    )
    ext = ExternalRepo(
        canonical_id="pkg:cargo/test-pkg-absorb-ok",
        display_name="test-pkg",
        latest_version="2.0.0",
    )
    other = ExternalRepo(
        canonical_id="pkg:npm/other-dep-absorb-ok",
        display_name="other",
        latest_version="0.1.0",
    )
    session.add_all([repo, ext, other])
    await session.commit()
    await session.refresh(repo)
    await session.refresh(ext)
    await session.refresh(other)

    edge = DependsOn(
        in_vertex_id=other.id,
        out_vertex_id=ext.id,
        confidence=EdgeConfidence.inferred_shadow,
    )
    session.add(edge)
    await session.commit()

    with patch("pg_atlas.procrastinate.upserts.get_session_factory", return_value=factory):
        result = await absorb_external_repo("pkg:cargo/test-pkg-absorb-ok", repo.id)

    assert result is True

    # Clear the identity map to see committed changes from the other session.
    await session.reset()

    # ExternalRepo should be gone.
    gone = (
        await session.execute(select(RepoVertex).where(RepoVertex.canonical_id == "pkg:cargo/test-pkg-absorb-ok"))
    ).scalar_one_or_none()
    assert gone is None

    # Edge should now point to repo.
    edges = (await session.execute(select(DependsOn).where(DependsOn.in_vertex_id == other.id))).scalars().all()
    assert len(edges) == 1
    assert edges[0].out_vertex_id == repo.id


@pytest.mark.skipif(not _DB_AVAILABLE, reason="No database configured")
async def test_absorb_external_repo_deduplicates_conflicts(
    upsert_test_env: tuple[async_sessionmaker[AsyncSession], AsyncSession],
) -> None:
    """Conflicting edges are deduplicated during absorption."""
    factory, session = upsert_test_env

    repo = Repo(
        canonical_id="pkg:github/test-org/test-repo-dedup",
        display_name="test-repo",
        visibility=Visibility.public,
        latest_version="1.0.0",
    )
    ext = ExternalRepo(
        canonical_id="pkg:cargo/test-pkg-dedup",
        display_name="test-pkg",
        latest_version="2.0.0",
    )
    other = ExternalRepo(
        canonical_id="pkg:npm/other-dep-dedup",
        display_name="other",
        latest_version="0.1.0",
    )
    session.add_all([repo, ext, other])
    await session.commit()
    await session.refresh(repo)
    await session.refresh(ext)
    await session.refresh(other)

    # Both edges: other -> ext AND other -> repo.
    # After absorb, both would be other -> repo — conflict.
    session.add(
        DependsOn(
            in_vertex_id=other.id,
            out_vertex_id=ext.id,
            confidence=EdgeConfidence.inferred_shadow,
        )
    )
    session.add(
        DependsOn(
            in_vertex_id=other.id,
            out_vertex_id=repo.id,
            confidence=EdgeConfidence.inferred_shadow,
        )
    )
    await session.commit()

    with patch("pg_atlas.procrastinate.upserts.get_session_factory", return_value=factory):
        result = await absorb_external_repo("pkg:cargo/test-pkg-dedup", repo.id)

    assert result is True

    await session.reset()

    # Only one edge from other -> repo should remain.
    edges = (await session.execute(select(DependsOn).where(DependsOn.in_vertex_id == other.id))).scalars().all()
    assert len(edges) == 1
    assert edges[0].out_vertex_id == repo.id


@pytest.mark.skipif(not _DB_AVAILABLE, reason="No database configured")
@pytest.mark.parametrize("out_direction", [True, False], ids=["out", "in"])
@pytest.mark.parametrize(
    ("target_confidence", "target_range", "external_confidence", "external_range", "expected_range"),
    [
        (EdgeConfidence.inferred_shadow, None, EdgeConfidence.verified_sbom, "1.2.3", "1.2.3"),
        (EdgeConfidence.verified_sbom, "2.0.0", EdgeConfidence.inferred_shadow, "1.2.3", "2.0.0"),
        (EdgeConfidence.verified_sbom, "2.0.0", EdgeConfidence.verified_sbom, "1.2.3", "2.0.0"),
        (EdgeConfidence.inferred_shadow, ">=1", EdgeConfidence.verified_sbom, None, None),
        (EdgeConfidence.verified_sbom, None, EdgeConfidence.verified_sbom, "1.2.3", None),
    ],
    ids=["upgrade", "preserve-verified", "both-verified", "copy-null-range", "preserve-verified-null-range"],
)
async def test_absorb_external_repo_preserves_verified_conflicts(
    upsert_test_env: tuple[async_sessionmaker[AsyncSession], AsyncSession],
    out_direction: bool,
    target_confidence: EdgeConfidence,
    target_range: str | None,
    external_confidence: EdgeConfidence,
    external_range: str | None,
    expected_range: str | None,
) -> None:
    """Verified evidence survives conflicts in either direction without changing unrelated edges."""
    factory, session = upsert_test_env
    repo = Repo(
        canonical_id="pkg:github/test-org/test-repo-verified-conflict",
        display_name="test-repo",
        visibility=Visibility.public,
        latest_version="1.0.0",
    )
    ext = ExternalRepo(
        canonical_id="pkg:cargo/test-pkg-verified-conflict",
        display_name="test-pkg",
        latest_version="1.0.0",
    )
    other = ExternalRepo(
        canonical_id="pkg:npm/other-verified-conflict",
        display_name="other",
        latest_version="1.0.0",
    )
    unrelated = ExternalRepo(
        canonical_id="pkg:npm/unrelated-verified-conflict",
        display_name="unrelated",
        latest_version="1.0.0",
    )
    session.add_all([repo, ext, other, unrelated])
    await session.commit()

    target_pair = (other.id, repo.id) if out_direction else (repo.id, other.id)
    external_pair = (other.id, ext.id) if out_direction else (ext.id, other.id)
    unrelated_pair = (unrelated.id, repo.id) if out_direction else (repo.id, unrelated.id)
    session.add_all(
        [
            DependsOn(
                in_vertex_id=target_pair[0],
                out_vertex_id=target_pair[1],
                confidence=target_confidence,
                version_range=target_range,
            ),
            DependsOn(
                in_vertex_id=external_pair[0],
                out_vertex_id=external_pair[1],
                confidence=external_confidence,
                version_range=external_range,
            ),
            DependsOn(
                in_vertex_id=unrelated_pair[0],
                out_vertex_id=unrelated_pair[1],
                confidence=EdgeConfidence.inferred_shadow,
                version_range=">=3",
            ),
        ]
    )
    await session.commit()

    with patch("pg_atlas.procrastinate.upserts.get_session_factory", return_value=factory):
        result = await absorb_external_repo(ext.canonical_id, repo.id)

    assert result is True
    await session.reset()

    gone = (await session.execute(select(RepoVertex).where(RepoVertex.id == ext.id))).scalar_one_or_none()
    assert gone is None
    target_edges = (
        (
            await session.execute(
                select(DependsOn).where(
                    DependsOn.in_vertex_id == target_pair[0],
                    DependsOn.out_vertex_id == target_pair[1],
                )
            )
        )
        .scalars()
        .all()
    )
    assert len(target_edges) == 1
    assert target_edges[0].confidence == EdgeConfidence.verified_sbom
    assert target_edges[0].version_range == expected_range
    unrelated_edge = (
        await session.execute(
            select(DependsOn).where(
                DependsOn.in_vertex_id == unrelated_pair[0],
                DependsOn.out_vertex_id == unrelated_pair[1],
            )
        )
    ).scalar_one()
    assert unrelated_edge.confidence == EdgeConfidence.inferred_shadow
    assert unrelated_edge.version_range == ">=3"


# ---------------------------------------------------------------------------
# demote_repo_to_redirect
# ---------------------------------------------------------------------------


@pytest.mark.skipif(not _DB_AVAILABLE, reason="No database configured")
@pytest.mark.parametrize("target_is_external", [False, True], ids=["repo-target", "external-target"])
async def test_demote_repo_to_redirect_repoints_edges_and_preserves_verified_evidence(
    upsert_test_env: tuple[async_sessionmaker[AsyncSession], AsyncSession],
    target_is_external: bool,
) -> None:
    """Demotion removes contributions, redirects edges, and preserves verified conflicts."""
    _, session = upsert_test_env
    token = uuid.uuid4().hex
    source = Repo(
        canonical_id=f"pkg:github/test-org/source-{token}",
        display_name="source",
        visibility=Visibility.public,
        latest_version="1.0.0",
    )
    if target_is_external:
        target: RepoVertex = ExternalRepo(
            canonical_id=f"pkg:npm/target-{token}",
            display_name="target",
            latest_version="1.0.0",
        )
    else:
        target = Repo(
            canonical_id=f"pkg:github/test-org/target-{token}",
            display_name="target",
            visibility=Visibility.public,
            latest_version="1.0.0",
        )
    incoming = Repo(
        canonical_id=f"pkg:github/test-org/incoming-{token}",
        display_name="incoming",
        visibility=Visibility.public,
        latest_version="1.0.0",
    )
    dependency = ExternalRepo(
        canonical_id=f"pkg:npm/dependency-{token}",
        display_name="dependency",
        latest_version="1.0.0",
    )
    unrelated_dependency = ExternalRepo(
        canonical_id=f"pkg:npm/unrelated-dependency-{token}",
        display_name="unrelated dependency",
        latest_version="1.0.0",
    )
    contributor = Contributor(email_hash=token, name="test contributor")
    session.add_all([source, target, incoming, dependency, unrelated_dependency, contributor])
    await session.flush()
    existing_redirect = RedirectVertex(
        canonical_id=f"pkg:github/test-org/old-alias-{token}",
        target_vertex_id=source.id,
        predicate=RedirectPredicate.fork_of,
    )
    session.add_all(
        [
            existing_redirect,
            DependsOn(
                in_vertex_id=incoming.id,
                out_vertex_id=source.id,
                confidence=EdgeConfidence.verified_sbom,
                version_range="^1.2",
            ),
            DependsOn(
                in_vertex_id=incoming.id,
                out_vertex_id=target.id,
                confidence=EdgeConfidence.inferred_shadow,
            ),
            DependsOn(
                in_vertex_id=source.id,
                out_vertex_id=dependency.id,
                confidence=EdgeConfidence.verified_sbom,
                version_range="<2",
            ),
            DependsOn(
                in_vertex_id=target.id,
                out_vertex_id=dependency.id,
                confidence=EdgeConfidence.inferred_shadow,
            ),
            DependsOn(in_vertex_id=source.id, out_vertex_id=unrelated_dependency.id),
            ContributedTo(
                contributor_id=contributor.id,
                repo_id=source.id,
                number_of_commits=1,
                first_commit_date=dt.datetime(2026, 1, 1, tzinfo=dt.UTC),
                last_commit_date=dt.datetime(2026, 1, 1, tzinfo=dt.UTC),
            ),
        ]
    )
    await session.commit()

    await demote_repo_to_redirect(
        session,
        repo_id=source.id,
        target_vertex_id=target.id,
        predicate=RedirectPredicate.fork_of,
    )
    await session.commit()
    await session.reset()

    redirected = await get_vertex(session, source.canonical_id)
    assert isinstance(redirected, RedirectVertex)
    assert redirected.target_vertex_id == target.id
    assert redirected.predicate == RedirectPredicate.fork_of
    assert (await session.execute(select(ContributedTo).where(ContributedTo.repo_id == source.id))).scalars().all() == []
    assert (
        await session.execute(select(RedirectVertex).where(RedirectVertex.id == existing_redirect.id))
    ).scalar_one().target_vertex_id == target.id

    incoming_edges = (await session.execute(select(DependsOn).where(DependsOn.in_vertex_id == incoming.id))).scalars().all()
    assert len(incoming_edges) == 1
    assert incoming_edges[0].out_vertex_id == target.id
    assert incoming_edges[0].confidence == EdgeConfidence.verified_sbom
    assert incoming_edges[0].version_range == "^1.2"

    outgoing_edges = (await session.execute(select(DependsOn).where(DependsOn.in_vertex_id == target.id))).scalars().all()
    assert len(outgoing_edges) == 2
    by_target = {edge.out_vertex_id: edge for edge in outgoing_edges}
    assert by_target[dependency.id].confidence == EdgeConfidence.verified_sbom
    assert by_target[unrelated_dependency.id].confidence == EdgeConfidence.inferred_shadow
    source_edges = await session.execute(
        select(DependsOn).where(or_(DependsOn.in_vertex_id == source.id, DependsOn.out_vertex_id == source.id))
    )
    assert source_edges.scalars().all() == []


@pytest.mark.skipif(not _DB_AVAILABLE, reason="No database configured")
async def test_demote_repo_to_redirect_updates_existing_redirect_and_removes_edges(
    upsert_test_env: tuple[async_sessionmaker[AsyncSession], AsyncSession],
) -> None:
    """Repeated demotion retargets existing redirects and removes attached dependencies."""
    _, session = upsert_test_env
    token = uuid.uuid4().hex
    old_target = Repo(
        canonical_id=f"pkg:github/test-org/old-target-{token}",
        display_name="old target",
        visibility=Visibility.public,
        latest_version="1.0.0",
    )
    new_target = ExternalRepo(
        canonical_id=f"pkg:npm/new-target-{token}",
        display_name="new target",
        latest_version="1.0.0",
    )
    peer = Repo(
        canonical_id=f"pkg:github/test-org/peer-{token}",
        display_name="peer",
        visibility=Visibility.public,
        latest_version="1.0.0",
    )
    session.add_all([old_target, new_target, peer])
    await session.flush()
    redirect = RedirectVertex(
        canonical_id=f"pkg:github/test-org/alias-{token}",
        target_vertex_id=old_target.id,
        predicate=RedirectPredicate.fork_of,
    )
    session.add(redirect)
    await session.flush()
    redirect_id = redirect.id
    session.add_all(
        [
            DependsOn(in_vertex_id=redirect_id, out_vertex_id=peer.id),
            DependsOn(in_vertex_id=peer.id, out_vertex_id=redirect_id),
        ]
    )
    await session.commit()

    await demote_repo_to_redirect(
        session,
        repo_id=redirect_id,
        target_vertex_id=new_target.id,
        predicate=RedirectPredicate.package_of,
    )
    await session.commit()
    await session.reset()

    updated_redirect = await get_vertex(session, redirect.canonical_id)
    assert isinstance(updated_redirect, RedirectVertex)
    assert updated_redirect.target_vertex_id == new_target.id
    assert updated_redirect.predicate == RedirectPredicate.package_of
    attached_edges = await session.execute(
        select(DependsOn).where(or_(DependsOn.in_vertex_id == redirect_id, DependsOn.out_vertex_id == redirect_id))
    )
    assert attached_edges.scalars().all() == []


@pytest.mark.skipif(not _DB_AVAILABLE, reason="No database configured")
async def test_demote_repo_to_redirect_rejects_invalid_targets(
    upsert_test_env: tuple[async_sessionmaker[AsyncSession], AsyncSession],
) -> None:
    """Demotion rejects self-redirects, missing targets, and redirect targets."""
    _, session = upsert_test_env
    token = uuid.uuid4().hex
    source = Repo(
        canonical_id=f"pkg:github/test-org/source-invalid-{token}",
        display_name="source",
        visibility=Visibility.public,
        latest_version="1.0.0",
    )
    valid_target = Repo(
        canonical_id=f"pkg:github/test-org/valid-target-{token}",
        display_name="target",
        visibility=Visibility.public,
        latest_version="1.0.0",
    )
    session.add_all([source, valid_target])
    await session.flush()
    redirect_target = RedirectVertex(
        canonical_id=f"pkg:github/test-org/redirect-target-{token}",
        target_vertex_id=valid_target.id,
        predicate=RedirectPredicate.fork_of,
    )
    session.add(redirect_target)
    await session.commit()

    source_id = source.id
    redirect_target_id = redirect_target.id
    for target_vertex_id in (source_id, -1, redirect_target_id):
        with pytest.raises(ValueError):
            await demote_repo_to_redirect(
                session,
                repo_id=source_id,
                target_vertex_id=target_vertex_id,
                predicate=RedirectPredicate.fork_of,
            )
        await session.rollback()


# ---------------------------------------------------------------------------
# find_repo_by_release_purl
# ---------------------------------------------------------------------------


@pytest.mark.skipif(not _DB_AVAILABLE, reason="No database configured")
async def test_find_repo_by_release_purl_found(
    upsert_test_env: tuple[async_sessionmaker[AsyncSession], AsyncSession],
) -> None:
    """find_repo_by_release_purl matches a Repo by its releases[].purl."""
    factory, session = upsert_test_env

    repo = Repo(
        canonical_id="pkg:github/test-org/test-repo-purl-find",
        display_name="test-repo",
        visibility=Visibility.public,
        latest_version="1.0.0",
        releases=[
            Release(version="1.0.0", release_date="", purl="pkg:cargo/test-find-pkg-unique"),
            Release(version="0.9.0", release_date="", purl="pkg:cargo/test-find-pkg-unique"),
        ],
    )
    session.add(repo)
    await session.commit()
    await session.refresh(repo)

    with patch("pg_atlas.procrastinate.upserts.get_session_factory", return_value=factory):
        result = await find_repo_by_release_purl("pkg:cargo/test-find-pkg-unique")

    assert result is not None
    vertex_id, canonical_id, project_id = result
    assert vertex_id == repo.id
    assert canonical_id == "pkg:github/test-org/test-repo-purl-find"
    assert project_id is None


@pytest.mark.skipif(not _DB_AVAILABLE, reason="No database configured")
async def test_find_repo_by_release_purl_not_found(
    upsert_test_env: tuple[async_sessionmaker[AsyncSession], AsyncSession],
) -> None:
    """find_repo_by_release_purl returns None for unmatched PURL."""
    factory, _ = upsert_test_env

    with patch("pg_atlas.procrastinate.upserts.get_session_factory", return_value=factory):
        result = await find_repo_by_release_purl("pkg:npm/nonexistent-ever-zz")

    assert result is None


@pytest.mark.skipif(not _DB_AVAILABLE, reason="No database configured")
async def test_clear_project_repo_associations_is_scoped(
    upsert_test_env: tuple[async_sessionmaker[AsyncSession], AsyncSession],
) -> None:
    """Cleanup clears stale membership without affecting retained or other-project repos."""
    factory, session = upsert_test_env
    unique_suffix = uuid.uuid4().hex

    project = Project(
        canonical_id=f"test:reconcile-project-{unique_suffix}",
        display_name="Reconcile Project",
        project_type=ProjectType.scf_project,
        activity_status=ActivityStatus.live,
    )
    other_project = Project(
        canonical_id=f"test:reconcile-other-project-{unique_suffix}",
        display_name="Other Project",
        project_type=ProjectType.scf_project,
        activity_status=ActivityStatus.live,
    )
    session.add_all([project, other_project])
    await session.commit()
    await session.refresh(project)
    await session.refresh(other_project)

    retained_repo = Repo(
        canonical_id=f"pkg:github/test-org/retained-{unique_suffix}",
        display_name="retained",
        visibility=Visibility.public,
        latest_version="1.0.0",
        project_id=project.id,
    )
    stale_repo = Repo(
        canonical_id=f"pkg:github/test-org/stale-{unique_suffix}",
        display_name="stale",
        visibility=Visibility.public,
        latest_version="1.0.0",
        project_id=project.id,
    )
    unavailable_repo = Repo(
        canonical_id=f"pkg:github/test-org/unavailable-{unique_suffix}",
        display_name="unavailable",
        visibility=Visibility.public,
        latest_version="1.0.0",
    )
    other_project_repo = Repo(
        canonical_id=f"pkg:github/test-org/other-{unique_suffix}",
        display_name="other",
        visibility=Visibility.public,
        latest_version="1.0.0",
        project_id=other_project.id,
    )
    session.add_all([retained_repo, stale_repo, unavailable_repo, other_project_repo])
    await session.commit()
    await session.refresh(retained_repo)
    await session.refresh(stale_repo)
    await session.refresh(unavailable_repo)
    await session.refresh(other_project_repo)

    with patch("pg_atlas.procrastinate.upserts.get_session_factory", return_value=factory):
        await clear_project_repo_associations(
            project.id,
            [retained_repo.canonical_id.swapcase(), unavailable_repo.canonical_id],
        )

    await session.reset()
    repos = (
        (
            await session.execute(
                select(Repo).where(Repo.id.in_([retained_repo.id, stale_repo.id, unavailable_repo.id, other_project_repo.id]))
            )
        )
        .scalars()
        .all()
    )
    repos_by_id = {repo.id: repo for repo in repos}

    assert repos_by_id[retained_repo.id].project_id == project.id
    assert repos_by_id[stale_repo.id].project_id is None
    assert repos_by_id[unavailable_repo.id].project_id is None
    assert repos_by_id[other_project_repo.id].project_id == other_project.id


@pytest.mark.skipif(not _DB_AVAILABLE, reason="No database configured")
async def test_upsert_project_stores_pg_award_only_on_insert(
    upsert_test_env: tuple[async_sessionmaker[AsyncSession], AsyncSession],
) -> None:
    """An insert stores pg_award; an update of the same project leaves it to the reconciliation."""
    factory, session = upsert_test_env
    canonical_id = f"test:pg-award-lifecycle-{uuid.uuid4().hex}"

    with patch("pg_atlas.procrastinate.upserts.get_session_factory", return_value=factory):
        project_id = await upsert_project(
            canonical_id=canonical_id,
            display_name="PG Award Lifecycle",
            project_type=ProjectType.scf_project,
            activity_status=ActivityStatus.live,
            pg_award=True,
        )
        updated_id = await upsert_project(
            canonical_id=canonical_id,
            display_name="PG Award Lifecycle Renamed",
            project_type=ProjectType.scf_project,
            activity_status=ActivityStatus.live,
            pg_award=False,
        )

    assert updated_id == project_id
    await session.reset()
    display_name, pg_award = (
        await session.execute(select(Project.display_name, Project.pg_award).where(Project.id == project_id))
    ).one()
    assert display_name == "PG Award Lifecycle Renamed"
    assert pg_award is True


@pytest.mark.skipif(not _DB_AVAILABLE, reason="No database configured")
async def test_upsert_repo_union_merges_releases(
    upsert_test_env: tuple[async_sessionmaker[AsyncSession], AsyncSession],
) -> None:
    """upsert_repo must union-merge releases instead of overwriting existing rows."""

    from pg_atlas.procrastinate.upserts import upsert_repo

    factory, session = upsert_test_env

    with patch("pg_atlas.procrastinate.upserts.get_session_factory", return_value=factory):
        repo_id = await upsert_repo(
            canonical_id="pkg:github/Test-Org/Release-Merge",
            display_name="release-merge",
            latest_version="1.0.0",
            releases=[Release(version="1.0.0", release_date="2025-01-01T00:00:00Z", purl="pkg:pub/release-merge")],
        )

        await upsert_repo(
            canonical_id="pkg:github/test-org/release-merge",
            display_name="release-merge",
            latest_version="1.1.0",
            releases=[Release(version="1.1.0", release_date="2025-02-01T00:00:00Z", purl="pkg:pub/release-merge")],
        )

    await session.reset()
    repo = (await session.execute(select(Repo).where(Repo.id == repo_id))).scalar_one()
    assert repo.canonical_id == "pkg:github/Test-Org/Release-Merge"
    assert repo.releases is not None
    assert [release.version for release in repo.releases] == ["1.1.0", "1.0.0"]


@pytest.mark.skipif(not _DB_AVAILABLE, reason="No database configured")
async def test_concurrent_upsert_repo_unique_violation_then_retry(
    upsert_test_env: tuple[async_sessionmaker[AsyncSession], AsyncSession],
) -> None:
    """Concurrent case variants race at the unique index; a later upsert reuses the winner."""

    from pg_atlas.procrastinate import upserts as upserts_module
    from pg_atlas.procrastinate.upserts import upsert_repo

    factory, _ = upsert_test_env
    suffix = uuid4().hex
    canonical_ids = (
        f"pkg:github/Race-Org/Repo-{suffix}",
        f"pkg:github/race-org/repo-{suffix}",
    )
    normalized_id = canonical_ids[0].lower()
    lookup_count = 0
    lookup_lock = asyncio.Lock()
    both_transactions_looked_up = asyncio.Event()
    original_get_vertex = upserts_module.get_vertex

    async def synchronized_get_vertex(session: AsyncSession, canonical_id: str) -> RepoVertex | None:
        nonlocal lookup_count
        vertex = await original_get_vertex(session, canonical_id)
        if canonical_id.lower() == normalized_id:
            async with lookup_lock:
                lookup_count += 1
                if lookup_count == 2:
                    both_transactions_looked_up.set()

            await both_transactions_looked_up.wait()

        return vertex

    with patch("pg_atlas.procrastinate.upserts.get_session_factory", return_value=factory):
        with patch("pg_atlas.procrastinate.upserts.get_vertex", new=synchronized_get_vertex):
            results = await asyncio.gather(
                *(
                    upsert_repo(
                        canonical_id=canonical_id,
                        display_name="race",
                        latest_version="1.0.0",
                    )
                    for canonical_id in canonical_ids
                ),
                return_exceptions=True,
            )

        successful_ids = [result for result in results if isinstance(result, int)]
        unique_violations = [result for result in results if isinstance(result, IntegrityError)]
        assert len(successful_ids) == 1
        assert len(unique_violations) == 1
        retried_id = await upsert_repo(
            canonical_id=canonical_ids[0].swapcase(),
            display_name="race",
            latest_version="1.0.0",
        )

    assert retried_id == successful_ids[0]


@pytest.mark.skipif(not _DB_AVAILABLE, reason="No database configured")
async def test_associate_repos_with_project_updates_matching_rows(
    upsert_test_env: tuple[async_sessionmaker[AsyncSession], AsyncSession],
) -> None:
    """Bulk association updates matching Repo rows and leaves others unchanged."""
    factory, session = upsert_test_env
    unique_suffix = uuid.uuid4().hex

    project = Project(
        canonical_id=f"test:bulk-associate-project-{unique_suffix}",
        display_name="Bulk Association Project",
        project_type=ProjectType.scf_project,
        activity_status=ActivityStatus.live,
    )
    matched_repo = Repo(
        canonical_id=f"pkg:github/test-org/bulk-associate-match-{unique_suffix}",
        display_name="matched",
        visibility=Visibility.public,
        latest_version="1.0.0",
    )
    unmatched_repo = Repo(
        canonical_id=f"pkg:github/test-org/bulk-associate-unmatched-{unique_suffix}",
        display_name="unmatched",
        visibility=Visibility.public,
        latest_version="1.0.0",
    )
    session.add_all([project, matched_repo, unmatched_repo])
    await session.commit()
    await session.refresh(project)
    await session.refresh(matched_repo)
    await session.refresh(unmatched_repo)

    with patch("pg_atlas.procrastinate.upserts.get_session_factory", return_value=factory):
        await associate_repos_with_project([matched_repo.canonical_id.swapcase()], project.id)

    await session.reset()
    matched = (await session.execute(select(Repo).where(Repo.id == matched_repo.id))).scalar_one()
    unmatched = (await session.execute(select(Repo).where(Repo.id == unmatched_repo.id))).scalar_one()

    assert matched.project_id == project.id
    assert unmatched.project_id is None


@pytest.mark.skipif(not _DB_AVAILABLE, reason="No database configured")
async def test_upsert_depends_on_insert_update_and_noop(
    upsert_test_env: tuple[async_sessionmaker[AsyncSession], AsyncSession],
) -> None:
    factory, session = upsert_test_env
    del factory

    source = ExternalRepo(
        canonical_id="pkg:npm/upsert-source",
        display_name="source",
        latest_version="1.0.0",
    )
    target = ExternalRepo(
        canonical_id="pkg:npm/upsert-target",
        display_name="target",
        latest_version="1.0.0",
    )
    session.add_all([source, target])
    await session.flush()

    inserted = await upsert_depends_on(
        session=session,
        in_vertex_id=source.id,
        out_vertex_id=target.id,
        version_range="^1.0",
        confidence=EdgeConfidence.inferred_shadow,
    )
    await session.flush()

    updated = await upsert_depends_on(
        session=session,
        in_vertex_id=source.id,
        out_vertex_id=target.id,
        version_range="^2.0",
        confidence=EdgeConfidence.inferred_shadow,
    )
    await session.flush()

    noop = await upsert_depends_on(
        session=session,
        in_vertex_id=source.id,
        out_vertex_id=target.id,
        version_range="^2.0",
        confidence=EdgeConfidence.inferred_shadow,
    )

    await session.commit()
    await session.refresh(source)
    await session.refresh(target)

    edge = (
        await session.execute(
            select(DependsOn).where(
                DependsOn.in_vertex_id == source.id,
                DependsOn.out_vertex_id == target.id,
            )
        )
    ).scalar_one()

    assert inserted is True
    assert updated is True
    assert noop is False
    assert edge.version_range == "^2.0"


@pytest.mark.skipif(not _DB_AVAILABLE, reason="No database configured")
async def test_upsert_depends_on_suppresses_inferred_edge_for_processed_root_sbom(
    upsert_test_env: tuple[async_sessionmaker[AsyncSession], AsyncSession],
) -> None:
    factory, session = upsert_test_env
    del factory

    suffix = uuid4().hex
    claim = f"covered-org/covered-{suffix}"
    source = Repo(
        canonical_id=f"pkg:github/{claim}",
        display_name=f"covered-{suffix}",
        visibility=Visibility.public,
        latest_version="",
    )
    target = ExternalRepo(
        canonical_id=f"pkg:npm/target-{suffix}",
        display_name=f"target-{suffix}",
        latest_version="1.0.0",
    )
    submission = SbomSubmission(
        repository_claim=claim,
        actor_claim="test-user",
        sbom_content_hash=(uuid4().hex * 2)[:64],
        artifact_path=f"sboms/{suffix}.spdx.json",
        status=SubmissionStatus.processed,
    )
    session.add_all([source, target, submission])
    await session.flush()

    created = await upsert_depends_on(
        session=session,
        in_vertex_id=source.id,
        out_vertex_id=target.id,
        confidence=EdgeConfidence.inferred_shadow,
    )
    await session.flush()

    edge = await session.scalar(
        select(DependsOn).where(
            DependsOn.in_vertex_id == source.id,
            DependsOn.out_vertex_id == target.id,
        )
    )

    assert created is False
    assert edge is None


@pytest.mark.skipif(not _DB_AVAILABLE, reason="No database configured")
async def test_upsert_depends_on_checked_coverage_skips_fallback(
    upsert_test_env: tuple[async_sessionmaker[AsyncSession], AsyncSession],
) -> None:
    factory, session = upsert_test_env
    del factory

    suffix = uuid4().hex
    source = Repo(
        canonical_id=f"pkg:github/check-org/check-{suffix}",
        display_name=f"check-{suffix}",
        visibility=Visibility.public,
        latest_version="",
    )
    target = ExternalRepo(
        canonical_id=f"pkg:npm/check-target-{suffix}",
        display_name=f"check-target-{suffix}",
        latest_version="1.0.0",
    )
    session.add_all([source, target])
    await session.flush()

    created = await upsert_depends_on(
        session=session,
        in_vertex_id=source.id,
        out_vertex_id=target.id,
        confidence=EdgeConfidence.inferred_shadow,
        sbom_coverage_checked=True,
    )
    await session.flush()

    edge = await session.scalar(
        select(DependsOn).where(
            DependsOn.in_vertex_id == source.id,
            DependsOn.out_vertex_id == target.id,
        )
    )

    assert created is True
    assert edge is not None


@pytest.mark.skipif(not _DB_AVAILABLE, reason="No database configured")
async def test_upsert_depends_on_preserves_verified_confidence(
    upsert_test_env: tuple[async_sessionmaker[AsyncSession], AsyncSession],
) -> None:
    factory, session = upsert_test_env
    del factory

    source = ExternalRepo(
        canonical_id="pkg:npm/upsert-source-verified",
        display_name="source",
        latest_version="1.0.0",
    )
    target = ExternalRepo(
        canonical_id="pkg:npm/upsert-target-verified",
        display_name="target",
        latest_version="1.0.0",
    )
    session.add_all([source, target])
    await session.flush()

    await upsert_depends_on(
        session=session,
        in_vertex_id=source.id,
        out_vertex_id=target.id,
        version_range="^1.0",
        confidence=EdgeConfidence.verified_sbom,
    )
    await session.flush()

    changed = await upsert_depends_on(
        session=session,
        in_vertex_id=source.id,
        out_vertex_id=target.id,
        version_range="^2.0",
        confidence=EdgeConfidence.inferred_shadow,
    )
    await session.commit()

    edge = (
        await session.execute(
            select(DependsOn).where(
                DependsOn.in_vertex_id == source.id,
                DependsOn.out_vertex_id == target.id,
            )
        )
    ).scalar_one()

    assert changed is True
    assert edge.version_range == "^2.0"
    assert edge.confidence == EdgeConfidence.verified_sbom


@pytest.mark.skipif(not _DB_AVAILABLE, reason="No database configured")
async def test_upsert_depends_on_preserves_range_when_inferred_range_is_null(
    upsert_test_env: tuple[async_sessionmaker[AsyncSession], AsyncSession],
) -> None:
    factory, session = upsert_test_env
    del factory

    suffix = uuid4().hex
    source = Repo(
        canonical_id=f"pkg:github/range-org/range-source-{suffix}",
        display_name=f"range-source-{suffix}",
        visibility=Visibility.public,
        latest_version="",
    )
    target = ExternalRepo(
        canonical_id=f"pkg:npm/range-target-{suffix}",
        display_name=f"range-target-{suffix}",
        latest_version="1.0.0",
    )
    session.add_all([source, target])
    await session.flush()

    await upsert_depends_on(
        session=session,
        in_vertex_id=source.id,
        out_vertex_id=target.id,
        version_range="^2.0.0",
        confidence=EdgeConfidence.inferred_shadow,
    )
    await session.flush()

    updated = await upsert_depends_on(
        session=session,
        in_vertex_id=source.id,
        out_vertex_id=target.id,
        version_range=None,
        confidence=EdgeConfidence.inferred_shadow,
    )
    await session.flush()

    edge = await session.scalar(
        select(DependsOn).where(
            DependsOn.in_vertex_id == source.id,
            DependsOn.out_vertex_id == target.id,
        )
    )

    assert updated is True
    assert edge is not None
    assert edge.version_range == "^2.0.0"


# ---------------------------------------------------------------------------
# record_pushed_at / persist_pushed_at
# ---------------------------------------------------------------------------


_T0 = dt.datetime(2026, 9, 1, 12, 0, tzinfo=dt.UTC)


async def _seed_pushed_repo(
    session: AsyncSession,
    marker: str,
    *,
    pushed_at: dt.datetime | None,
    observed_at: dt.datetime | None,
) -> int:
    suffix = uuid4().hex[:8]
    repo = Repo(
        canonical_id=f"pkg:github/test-org/pushed-at-{marker}-{suffix}",
        display_name=f"pushed-at-{marker}-{suffix}",
        visibility=Visibility.public,
        latest_version="1.0.0",
        pushed_at=pushed_at,
        pushed_at_observed_at=observed_at,
    )
    session.add(repo)
    await session.commit()

    return repo.id


async def _stored_push(session: AsyncSession, repo_id: int) -> tuple[dt.datetime | None, dt.datetime | None]:
    session.expire_all()
    row = (await session.execute(select(Repo.pushed_at, Repo.pushed_at_observed_at).where(Repo.id == repo_id))).one()

    return row[0], row[1]


@pytest.mark.skipif(not _DB_AVAILABLE, reason="No database configured")
async def test_record_pushed_at_later_push_moves_both_columns(
    upsert_test_env: tuple[async_sessionmaker[AsyncSession], AsyncSession],
) -> None:
    """A later push time replaces the stored one together with its observation time."""

    from pg_atlas.procrastinate.upserts import record_pushed_at

    _, session = upsert_test_env
    repo_id = await _seed_pushed_repo(session, "later", pushed_at=_T0, observed_at=_T0 + dt.timedelta(hours=5))

    changed = await record_pushed_at(session, repo_id, _T0 + dt.timedelta(days=1), _T0 + dt.timedelta(days=1, hours=1))
    await session.commit()

    assert changed is True
    assert await _stored_push(session, repo_id) == (_T0 + dt.timedelta(days=1), _T0 + dt.timedelta(days=1, hours=1))


@pytest.mark.skipif(not _DB_AVAILABLE, reason="No database configured")
async def test_record_pushed_at_fills_an_empty_row(
    upsert_test_env: tuple[async_sessionmaker[AsyncSession], AsyncSession],
) -> None:
    from pg_atlas.procrastinate.upserts import record_pushed_at

    _, session = upsert_test_env
    repo_id = await _seed_pushed_repo(session, "empty", pushed_at=None, observed_at=None)

    changed = await record_pushed_at(session, repo_id, _T0, _T0 + dt.timedelta(minutes=5))
    await session.commit()

    assert changed is True
    assert await _stored_push(session, repo_id) == (_T0, _T0 + dt.timedelta(minutes=5))


@pytest.mark.skipif(not _DB_AVAILABLE, reason="No database configured")
async def test_record_pushed_at_equal_push_keeps_the_latest_observation(
    upsert_test_env: tuple[async_sessionmaker[AsyncSession], AsyncSession],
) -> None:
    """Re-observing the same push only ever moves the observation time forward."""

    from pg_atlas.procrastinate.upserts import record_pushed_at

    _, session = upsert_test_env
    stored_observed = _T0 + dt.timedelta(hours=5)
    repo_id = await _seed_pushed_repo(session, "equal", pushed_at=_T0, observed_at=stored_observed)

    # An earlier observation of the same push (e.g. a cached listing) changes nothing.
    changed_earlier = await record_pushed_at(session, repo_id, _T0, _T0 + dt.timedelta(hours=1))
    await session.commit()

    assert changed_earlier is False
    assert await _stored_push(session, repo_id) == (_T0, stored_observed)

    # A later observation of the same push advances the observation time.
    changed_later = await record_pushed_at(session, repo_id, _T0, _T0 + dt.timedelta(days=2))
    await session.commit()

    assert changed_later is True
    assert await _stored_push(session, repo_id) == (_T0, _T0 + dt.timedelta(days=2))


@pytest.mark.skipif(not _DB_AVAILABLE, reason="No database configured")
async def test_record_pushed_at_equal_push_fills_a_missing_observation(
    upsert_test_env: tuple[async_sessionmaker[AsyncSession], AsyncSession],
) -> None:
    """An equal push fills a missing observation time."""

    from pg_atlas.procrastinate.upserts import record_pushed_at

    _, session = upsert_test_env
    repo_id = await _seed_pushed_repo(session, "equal-null", pushed_at=_T0, observed_at=None)

    changed = await record_pushed_at(session, repo_id, _T0, _T0 + dt.timedelta(hours=2))
    await session.commit()

    assert changed is True
    assert await _stored_push(session, repo_id) == (_T0, _T0 + dt.timedelta(hours=2))


@pytest.mark.skipif(not _DB_AVAILABLE, reason="No database configured")
async def test_record_pushed_at_earlier_push_changes_nothing(
    upsert_test_env: tuple[async_sessionmaker[AsyncSession], AsyncSession],
) -> None:
    """``pushed_at`` never moves backwards, whatever the incoming observation time."""

    from pg_atlas.procrastinate.upserts import record_pushed_at

    _, session = upsert_test_env
    stored_observed = _T0 + dt.timedelta(hours=5)
    repo_id = await _seed_pushed_repo(session, "earlier", pushed_at=_T0, observed_at=stored_observed)

    changed = await record_pushed_at(session, repo_id, _T0 - dt.timedelta(days=3), _T0 + dt.timedelta(days=10))
    await session.commit()

    assert changed is False
    assert await _stored_push(session, repo_id) == (_T0, stored_observed)


@pytest.mark.skipif(not _DB_AVAILABLE, reason="No database configured")
@pytest.mark.parametrize(
    ("pushed_at", "observed_at"),
    [
        (None, _T0),
        (_T0 + dt.timedelta(days=1), None),
        (dt.datetime(2026, 9, 2, 12, 0), _T0 + dt.timedelta(days=1)),
        (_T0 + dt.timedelta(days=1), dt.datetime(2026, 9, 2, 12, 0)),
    ],
    ids=["pushed-none", "observed-none", "pushed-naive", "observed-naive"],
)
async def test_record_pushed_at_rejects_missing_or_naive_values(
    upsert_test_env: tuple[async_sessionmaker[AsyncSession], AsyncSession],
    caplog: pytest.LogCaptureFixture,
    pushed_at: dt.datetime | None,
    observed_at: dt.datetime | None,
) -> None:
    from pg_atlas.procrastinate.upserts import record_pushed_at

    _, session = upsert_test_env
    stored_observed = _T0 + dt.timedelta(hours=5)
    repo_id = await _seed_pushed_repo(session, "reject", pushed_at=_T0, observed_at=stored_observed)

    with caplog.at_level("WARNING", logger="pg_atlas.procrastinate.upserts"):
        changed = await record_pushed_at(session, repo_id, pushed_at, observed_at)
    await session.commit()

    assert changed is False
    assert "record_pushed_at" in caplog.text
    assert await _stored_push(session, repo_id) == (_T0, stored_observed)


@pytest.mark.skipif(not _DB_AVAILABLE, reason="No database configured")
async def test_persist_pushed_at_commits_in_its_own_session(
    upsert_test_env: tuple[async_sessionmaker[AsyncSession], AsyncSession],
) -> None:
    from pg_atlas.procrastinate.upserts import persist_pushed_at

    factory, session = upsert_test_env
    repo_id = await _seed_pushed_repo(session, "wrapper", pushed_at=_T0, observed_at=_T0)

    with patch("pg_atlas.procrastinate.upserts.get_session_factory", return_value=factory):
        changed = await persist_pushed_at(repo_id, _T0 + dt.timedelta(days=1), _T0 + dt.timedelta(days=1, minutes=1))

    assert changed is True
    assert await _stored_push(session, repo_id) == (_T0 + dt.timedelta(days=1), _T0 + dt.timedelta(days=1, minutes=1))


@pytest.mark.skipif(not _DB_AVAILABLE, reason="No database configured")
async def test_record_pushed_at_identical_observation_leaves_the_row_untouched(
    upsert_test_env: tuple[async_sessionmaker[AsyncSession], AsyncSession],
) -> None:
    """Replaying the stored push and observation pair changes nothing, not even ``updated_at``."""

    from pg_atlas.procrastinate.upserts import record_pushed_at

    _, session = upsert_test_env
    stored_observed = _T0 + dt.timedelta(hours=5)
    repo_id = await _seed_pushed_repo(session, "identical", pushed_at=_T0, observed_at=stored_observed)
    updated_before = (await session.execute(select(Repo.updated_at).where(Repo.id == repo_id))).scalar_one()

    changed = await record_pushed_at(session, repo_id, _T0, stored_observed)
    await session.commit()

    assert changed is False
    assert await _stored_push(session, repo_id) == (_T0, stored_observed)
    updated_after = (await session.execute(select(Repo.updated_at).where(Repo.id == repo_id))).scalar_one()
    assert updated_after == updated_before


@pytest.mark.skipif(not _DB_AVAILABLE, reason="No database configured")
async def test_record_pushed_at_later_push_keeps_its_own_older_observation_time(
    upsert_test_env: tuple[async_sessionmaker[AsyncSession], AsyncSession],
) -> None:
    """A later push takes the observation time it was seen at, even one before the stored observation."""

    from pg_atlas.procrastinate.upserts import record_pushed_at

    _, session = upsert_test_env
    repo_id = await _seed_pushed_repo(session, "pairing", pushed_at=_T0, observed_at=_T0 + dt.timedelta(days=3))

    changed = await record_pushed_at(session, repo_id, _T0 + dt.timedelta(days=1), _T0 + dt.timedelta(days=2))
    await session.commit()

    assert changed is True
    assert await _stored_push(session, repo_id) == (_T0 + dt.timedelta(days=1), _T0 + dt.timedelta(days=2))
