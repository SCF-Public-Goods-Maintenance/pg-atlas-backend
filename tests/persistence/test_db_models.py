"""
Database model smoke tests.

These tests require a live PostgreSQL instance with the schema already applied.

All tests in this module are automatically skipped when ``PG_ATLAS_DATABASE_URL`` is
not set in the environment.

SPDX-FileCopyrightText: 2026 PG Atlas contributors
SPDX-License-Identifier: MPL-2.0
"""

from __future__ import annotations

from collections.abc import AsyncGenerator

import pytest
from sqlalchemy import func, select, text
from sqlalchemy.ext.asyncio import AsyncSession

from pg_atlas.db_models import (
    DependsOn,
    ExternalRepo,
    GitLogArtifact,
    Project,
    RedirectVertex,
    Repo,
    RepoVertex,
    SbomSubmission,
)
from pg_atlas.db_models.base import (
    ActivityStatus,
    EdgeConfidence,
    ProjectType,
    RedirectPredicate,
    RepoVertexType,
    SubmissionStatus,
    Visibility,
)
from pg_atlas.db_models.vertex_ops import get_all_vertices, get_vertex
from tests.db_cleanup import DB_MODELS_TABLE_SPECS, capture_snapshot, cleanup_created_rows


@pytest.fixture(autouse=True)
async def _cleanup_db_rows_for_model_tests(  # pyright: ignore[reportUnusedFunction]
    request: pytest.FixtureRequest,
    db_session: AsyncSession,
) -> AsyncGenerator[None, None]:
    """
    Remove only rows created by model tests that use ``db_session``.
    """

    if "db_session" not in request.fixturenames:
        yield

        return

    snapshot = await capture_snapshot(db_session, DB_MODELS_TABLE_SPECS)
    yield
    await cleanup_created_rows(db_session, DB_MODELS_TABLE_SPECS, snapshot)


# ---------------------------------------------------------------------------
# Vertex round-trip tests
# ---------------------------------------------------------------------------


async def test_project_roundtrip(db_session: AsyncSession) -> None:
    """Insert a Project and read it back by canonical_id."""
    proj = Project(
        canonical_id="daoip-5:stellar:project:test-project",
        display_name="Test Project",
        project_type=ProjectType.scf_project,
        activity_status=ActivityStatus.live,
    )
    db_session.add(proj)
    await db_session.flush()

    result = await db_session.scalar(select(Project).where(Project.canonical_id == "daoip-5:stellar:project:test-project"))
    assert result is not None
    assert result.display_name == "Test Project"
    assert result.project_type is ProjectType.scf_project
    assert result.updated_at is not None


async def test_repo_vertex_roundtrip(db_session: AsyncSession) -> None:
    """Insert a Repo (JTI subtype) and confirm polymorphic identity is set correctly."""
    repo = Repo(
        canonical_id="github:test-org/test-repo",
        display_name="test-repo",
        visibility=Visibility.public,
        latest_version="1.0.0",
    )
    db_session.add(repo)
    await db_session.flush()

    # Query via the JTI base to verify polymorphic loading
    result = await db_session.scalar(select(Repo).where(Repo.canonical_id == "github:test-org/test-repo"))
    assert result is not None
    assert isinstance(result, Repo)
    assert result.vertex_type == RepoVertexType.repo


async def test_external_repo_roundtrip(db_session: AsyncSession) -> None:
    """Insert an ExternalRepo and confirm the JTI discriminator is set correctly."""
    ext = ExternalRepo(
        canonical_id="npm:express",
        display_name="express",
        latest_version="4.18.2",
    )
    db_session.add(ext)
    await db_session.flush()

    result = await db_session.scalar(select(ExternalRepo).where(ExternalRepo.canonical_id == "npm:express"))
    assert result is not None
    assert result.vertex_type == RepoVertexType.external_repo


async def test_redirect_vertex_roundtrip_and_polymorphic_loading(db_session: AsyncSession) -> None:
    """Persist a redirect, then load its subtype and target through RepoVertex queries."""
    target = Repo(
        canonical_id="github:test-org/redirect-target",
        display_name="redirect-target",
        visibility=Visibility.public,
        latest_version="1.0.0",
    )
    db_session.add(target)
    await db_session.flush()

    redirect = RedirectVertex(
        canonical_id="github:test-org/redirect-fork",
        target_vertex_id=target.id,
        predicate=RedirectPredicate.fork_of,
    )
    db_session.add(redirect)
    await db_session.flush()

    result = await get_vertex(db_session, redirect.canonical_id)
    all_vertices = await get_all_vertices(db_session)

    assert isinstance(result, RedirectVertex)
    assert result.vertex_type is RepoVertexType.redirect
    assert result.predicate is RedirectPredicate.fork_of
    assert result.target_vertex.canonical_id == target.canonical_id
    assert any(isinstance(vertex, RedirectVertex) and vertex.id == redirect.id for vertex in all_vertices)


async def test_redirect_vertex_delete_cascades_to_child_table(db_session: AsyncSession) -> None:
    """Deleting a redirect base vertex removes its joined child row."""
    target = ExternalRepo(canonical_id="pkg:npm/redirect-target", display_name="target", latest_version="1.0.0")
    db_session.add(target)
    await db_session.flush()

    redirect = RedirectVertex(
        canonical_id="github:test-org/redirect-base-cascade",
        target_vertex_id=target.id,
        predicate=RedirectPredicate.package_of,
    )
    db_session.add(redirect)
    await db_session.flush()
    redirect_id = redirect.id

    await db_session.execute(text("DELETE FROM repo_vertices WHERE id = :id"), {"id": redirect_id})

    child_count = await db_session.scalar(
        select(func.count()).select_from(RedirectVertex.__table__).where(RedirectVertex.__table__.c.id == redirect_id)
    )
    base_vertex = await db_session.scalar(select(RepoVertex).where(RepoVertex.id == redirect_id))
    assert child_count == 0
    assert base_vertex is None


async def test_redirect_vertex_target_delete_cascades_to_child_table(db_session: AsyncSession) -> None:
    """Deleting a redirect target cascades through the target foreign key."""
    target = Repo(
        canonical_id="github:test-org/redirect-target-cascade",
        display_name="redirect-target-cascade",
        visibility=Visibility.public,
        latest_version="1.0.0",
    )
    db_session.add(target)
    await db_session.flush()

    redirect = RedirectVertex(
        canonical_id="github:test-org/redirect-target-cascade-alias",
        target_vertex_id=target.id,
        predicate=RedirectPredicate.fork_of,
    )
    db_session.add(redirect)
    await db_session.flush()
    redirect_id = redirect.id

    await db_session.delete(target)
    await db_session.flush()

    child_count = await db_session.scalar(
        select(func.count()).select_from(RedirectVertex.__table__).where(RedirectVertex.__table__.c.id == redirect_id)
    )
    assert child_count == 0


# ---------------------------------------------------------------------------
# Edge round-trip test
# ---------------------------------------------------------------------------


async def test_depends_on_edge_roundtrip(db_session: AsyncSession) -> None:
    """Insert Repo → ExternalRepo depends_on edge and read it back."""
    repo = Repo(
        canonical_id="github:test-org/edge-test-repo",
        display_name="edge-test-repo",
        visibility=Visibility.public,
        latest_version="0.1.0",
    )
    ext = ExternalRepo(canonical_id="npm:lodash", display_name="lodash", latest_version="4.17.21")
    db_session.add_all([repo, ext])
    await db_session.flush()

    edge = DependsOn(
        in_vertex_id=repo.id,
        out_vertex_id=ext.id,
        version_range="^4.17.0",
        confidence=EdgeConfidence.verified_sbom,
    )
    db_session.add(edge)
    await db_session.flush()

    result = await db_session.scalar(
        select(DependsOn).where(
            DependsOn.in_vertex_id == repo.id,
            DependsOn.out_vertex_id == ext.id,
        )
    )
    assert result is not None
    assert result.version_range == "^4.17.0"
    assert result.confidence is EdgeConfidence.verified_sbom


# ---------------------------------------------------------------------------
# SbomSubmission content hash test
# ---------------------------------------------------------------------------


async def test_sbom_submission_content_hash_roundtrip(db_session: AsyncSession) -> None:
    """Verify HexBinary stores and retrieves the SHA-256 digest correctly."""
    sha256_hex = "a" * 64  # 64-char hex string = 32 bytes
    sub = SbomSubmission(
        repository_claim="test-org/test-repo",
        actor_claim="test-user",
        sbom_content_hash=sha256_hex,
        artifact_path="",
    )
    db_session.add(sub)
    await db_session.flush()

    result = await db_session.scalar(select(SbomSubmission).where(SbomSubmission.id == sub.id))
    assert result is not None
    assert result.sbom_content_hash == sha256_hex
    assert result.status is SubmissionStatus.pending
    assert result.submitted_at is not None


def test_sbom_submission_supports_skipped_status_and_replacement_link() -> None:
    """Skipped submissions can identify the submission that replaced or originated them."""

    assert SubmissionStatus.skipped.value == "skipped"

    replacement_column = SbomSubmission.__table__.c.replaced_by_submission_id
    assert replacement_column.nullable is True


async def test_gitlog_artifact_roundtrip(db_session: AsyncSession) -> None:
    """Insert GitLogArtifact row and verify round-trip fields."""

    repo = Repo(
        canonical_id="github:test-org/gitlog-artifact-repo",
        display_name="gitlog-artifact-repo",
        visibility=Visibility.public,
        latest_version="1.0.0",
    )
    db_session.add(repo)
    await db_session.flush()

    row = GitLogArtifact(
        repo_vertex_id=repo.id,
        since_months=24,
        artifact_path="git-logs/test-org/gitlog-artifact-repo.gitlog",
        gitlog_content_hash="b" * 64,
        status=SubmissionStatus.processed,
    )
    db_session.add(row)
    await db_session.flush()

    result = await db_session.scalar(select(GitLogArtifact).where(GitLogArtifact.id == row.id))
    assert result is not None
    assert result.repo_vertex_id == repo.id
    assert result.since_months == 24
    assert result.status is SubmissionStatus.processed
    assert result.gitlog_content_hash == "b" * 64
