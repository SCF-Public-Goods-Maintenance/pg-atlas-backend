"""
Tests for task monitoring event-history backfill migration.

SPDX-FileCopyrightText: 2026 PG Atlas contributors
SPDX-License-Identifier: MPL-2.0
"""

from __future__ import annotations

import datetime as dt
import importlib.util
from collections.abc import AsyncGenerator
from pathlib import Path
from types import ModuleType

import pytest
import sqlalchemy as sa
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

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
    / "20261231_1050_8c4d5e6f7a8b_backfill_task_status_counts.py"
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


async def test_backfill_merges_legacy_and_current_task_names(
    connection: AsyncConnection,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Backfill snapshots merge old and new task names and assert exact status counts."""
    old_task_name = "pg_atlas.procrastinate.tasks.process_sbom_submission"
    current_task_name = "process_sbom_submission"

    def _seed(sync_connection: sa.Connection) -> tuple[int, int, int]:
        sync_connection.execute(sa.text("DELETE FROM procrastinate_events"))

        legacy_id = sync_connection.execute(
            sa.text(
                """
                INSERT INTO procrastinate_jobs (
                    queue_name, task_name, priority, args, status
                )
                VALUES (
                    'sbom',
                    :old_task_name,
                    0,
                    '{}'::jsonb,
                    'todo'::procrastinate_job_status
                )
                RETURNING id
                """
            ),
            {"old_task_name": old_task_name},
        ).scalar_one()

        current_id = sync_connection.execute(
            sa.text(
                """
                INSERT INTO procrastinate_jobs (
                    queue_name, task_name, priority, args, status
                )
                VALUES (
                    'sbom',
                    :current_task_name,
                    0,
                    '{}'::jsonb,
                    'todo'::procrastinate_job_status
                )
                RETURNING id
                """
            ),
            {"current_task_name": current_task_name},
        ).scalar_one()

        failed_id = sync_connection.execute(
            sa.text(
                """
                INSERT INTO procrastinate_jobs (
                    queue_name, task_name, priority, args, status
                )
                VALUES (
                    'sbom',
                    :old_task_name,
                    0,
                    '{}'::jsonb,
                    'todo'::procrastinate_job_status
                )
                RETURNING id
                """
            ),
            {"old_task_name": old_task_name},
        ).scalar_one()

        job_ids = (legacy_id, current_id, failed_id)
        sync_connection.execute(
            sa.text(
                """
                DELETE FROM procrastinate_events
                WHERE job_id = ANY(:job_ids)
                """
            ),
            {"job_ids": list(job_ids)},
        )

        events = (
            (legacy_id, "started", dt.datetime(2026, 3, 31, 12, 34, 10, tzinfo=dt.UTC)),
            (legacy_id, "succeeded", dt.datetime(2026, 4, 1, 12, 35, 10, tzinfo=dt.UTC)),
            (current_id, "started", dt.datetime(2026, 3, 31, 12, 34, 10, tzinfo=dt.UTC)),
            (current_id, "succeeded", dt.datetime(2026, 4, 1, 12, 35, 10, tzinfo=dt.UTC)),
            (failed_id, "started", dt.datetime(2026, 3, 31, 12, 34, 10, tzinfo=dt.UTC)),
            (failed_id, "failed", dt.datetime(2026, 4, 1, 12, 35, 10, tzinfo=dt.UTC)),
        )
        for job_id, event_type, event_at in events:
            sync_connection.execute(
                sa.text(
                    """
                    INSERT INTO procrastinate_events (job_id, type, at)
                    VALUES (
                        :job_id,
                        CAST(:event_type AS procrastinate_job_event_type),
                        CAST(:event_at AS timestamptz)
                    )
                    """
                ),
                {"job_id": job_id, "event_type": event_type, "event_at": event_at},
            )

        return legacy_id, current_id, failed_id

    await connection.run_sync(_seed)

    def _upgrade(sync_connection: sa.Connection) -> None:
        migration = _load_migration(
            _DATA_MIGRATION_PATH,
            "backfill_task_status_counts",
        )
        monkeypatch.setattr(migration.op, "get_bind", lambda: sync_connection)
        migration.upgrade()

    await connection.run_sync(_upgrade)

    count_result = await connection.execute(
        sa.text(
            """
            SELECT snapshot.captured_at,
                   snapshot.retention_days,
                   count.task_name,
                   count.status,
                   count.count
            FROM task_monitoring_snapshots snapshot
            JOIN task_status_counts count
              ON count.snapshot_id = snapshot.id
            WHERE snapshot.source = 'backfill'
              AND snapshot.captured_at >= CAST('2026-03-31 00:00:00+00' AS timestamptz)
              AND snapshot.captured_at <= CAST('2026-04-01 00:00:00+00' AS timestamptz)
              AND count.task_name = 'process_sbom_submission'
            ORDER BY snapshot.captured_at, count.status
            """
        )
    )
    counts = list(count_result)

    assert len(counts) == 3
    assert {(row.captured_at.day, row.status, row.count) for row in counts} == {
        (31, "doing", 3),
        (1, "failed", 1),
        (1, "succeeded", 2),
    }
    assert {(row.captured_at.day, row.retention_days) for row in counts} == {
        (31, 1),
        (1, 2),
    }
