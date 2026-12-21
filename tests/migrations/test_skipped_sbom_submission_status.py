"""Tests for skipped SBOM submission schema and historical data migration."""

from __future__ import annotations

import datetime as dt
import importlib.util
import uuid
from collections.abc import AsyncGenerator
from pathlib import Path
from types import ModuleType

import pytest
import sqlalchemy as sa
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine, AsyncSession

from pg_atlas.db_models.base import SubmissionStatus
from pg_atlas.db_models.sbom_submission import SbomSubmission
from tests.conftest import get_test_database_url

pytestmark = pytest.mark.skipif(
    not get_test_database_url(),
    reason="PG_ATLAS_DATABASE_URL / PG_ATLAS_TEST_DATABASE_URL not set; skipping database integration tests",
)

_DATA_MIGRATION_PATH = (
    Path(__file__).resolve().parents[2]
    / "pg_atlas"
    / "migrations"
    / "versions"
    / "20261218_1215_5c2d3e4f5a6b_migrate_skipped_sbom_submission_data.py"
)


def _load_migration(path: Path, name: str) -> ModuleType:
    """Load a migration module directly for an isolated test."""

    spec = importlib.util.spec_from_file_location(name, path)
    assert spec is not None and spec.loader is not None
    migration = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(migration)

    return migration


@pytest.fixture
async def connection(db_engine: AsyncEngine) -> AsyncGenerator[AsyncConnection]:
    """Yield a connection in a transaction that is rolled back after the test."""

    async with db_engine.connect() as conn:
        transaction = await conn.begin()
        try:
            yield conn
        finally:
            await transaction.rollback()


async def test_skipped_migration_preserves_duplicate_original(
    connection: AsyncConnection,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Redirect and duplicate rows receive deterministic skipped audit states."""

    suffix = uuid.uuid4().hex
    redirect_repo = f"test-org/redirect-{suffix}"
    duplicate_repo = f"test-org/duplicate-{suffix}"
    failed_repo = f"test-org/failed-{suffix}"
    duplicate_hash = "d" * 64

    async with AsyncSession(
        bind=connection,
        expire_on_commit=False,
        join_transaction_mode="create_savepoint",
    ) as session:
        redirect = SbomSubmission(
            repository_claim=redirect_repo,
            actor_claim="test-user",
            sbom_content_hash="a" * 64,
            artifact_path="sboms/redirect.spdx.json",
            status=SubmissionStatus.processed,
        )
        original = SbomSubmission(
            repository_claim=duplicate_repo,
            actor_claim="test-user",
            sbom_content_hash=duplicate_hash,
            artifact_path="sboms/original.spdx.json",
            status=SubmissionStatus.processed,
        )
        original.processed_at = dt.datetime.now(dt.UTC)
        duplicate = SbomSubmission(
            repository_claim=duplicate_repo,
            actor_claim="test-user",
            sbom_content_hash=duplicate_hash,
            artifact_path="sboms/duplicate.spdx.json",
            status=SubmissionStatus.pending,
        )
        failed = SbomSubmission(
            repository_claim=failed_repo,
            actor_claim="test-user",
            sbom_content_hash="f" * 64,
            artifact_path="sboms/failed.spdx.json",
            status=SubmissionStatus.failed,
            error_detail="missing artifact",
        )
        session.add_all([redirect, original, duplicate, failed])
        await session.commit()

        redirect_id = redirect.id
        original_id = original.id
        duplicate_id = duplicate.id
        failed_id = failed.id

    def _upgrade(sync_connection: sa.Connection) -> None:
        migration = _load_migration(_DATA_MIGRATION_PATH, "migrate_skipped_sbom_submission_data")
        monkeypatch.setattr(migration.op, "get_bind", lambda: sync_connection)
        migration.upgrade()

    await connection.run_sync(_upgrade)

    async with AsyncSession(
        bind=connection,
        expire_on_commit=False,
        join_transaction_mode="create_savepoint",
    ) as session:
        redirect = await session.get(SbomSubmission, redirect_id)
        original = await session.get(SbomSubmission, original_id)
        duplicate = await session.get(SbomSubmission, duplicate_id)
        failed = await session.get(SbomSubmission, failed_id)

        assert redirect is not None
        assert redirect.status is SubmissionStatus.skipped
        assert redirect.processed_at is None
        assert redirect.replaced_by_submission_id is None

        assert original is not None
        assert original.status is SubmissionStatus.processed

        assert duplicate is not None
        assert duplicate.status is SubmissionStatus.skipped
        assert duplicate.replaced_by_submission_id == original_id
        assert duplicate.error_detail is None

        assert failed is not None
        assert failed.status is SubmissionStatus.failed
        assert failed.replaced_by_submission_id is None
