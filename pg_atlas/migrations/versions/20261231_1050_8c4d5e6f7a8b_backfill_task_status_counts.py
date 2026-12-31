"""Backfill task status monitoring snapshots from retained event history.

Revision ID: 8c4d5e6f7a8b
Revises: 7b8c1d2e3f4a
Create Date: 2026-12-31 10:50:00
"""

from __future__ import annotations

import datetime as dt
import logging
from collections import defaultdict

import sqlalchemy as sa
from alembic import op

revision = "8c4d5e6f7a8b"
down_revision = "7b8c1d2e3f4a"
branch_labels = None
depends_on = None

TASK_NAME_PREFIX = "pg_atlas.procrastinate.tasks."
EVENT_PAGE_SIZE = 10_000

logger = logging.getLogger("alembic.runtime.migration")


def _bucket(timestamp: dt.datetime) -> dt.datetime:
    """Round a timestamp down to the start of its UTC day."""
    return timestamp.replace(hour=0, minute=0, second=0, microsecond=0)


def _normalize_task_name(task_name: str) -> str:
    """Return the short task name for legacy and current task names."""
    return task_name.removeprefix(TASK_NAME_PREFIX)


def _apply_event(state: str, event_type: str) -> str:
    """Map a Procrastinate event to the status represented by the job."""
    if event_type in {"deferred", "deferred_for_retry", "retried"}:
        return "todo"
    if event_type == "started":
        return "doing"
    if event_type in {"failed", "succeeded", "cancelled", "aborted"}:
        return event_type

    return state


def _delete_backfill_rows(connection: sa.Connection) -> None:
    """Delete existing backfill counts and snapshots before replay."""
    connection.execute(
        sa.text(
            """
            DELETE FROM task_status_counts
            WHERE snapshot_id IN (
                SELECT id
                FROM task_monitoring_snapshots
                WHERE source = 'backfill'
            )
            """
        )
    )
    connection.execute(
        sa.text(
            """
            DELETE FROM task_monitoring_snapshots
            WHERE source = 'backfill'
            """
        )
    )


def _backfill_task_status_counts(connection: sa.Connection) -> int:
    """Stream retained event history and write one backfill snapshot per UTC day."""
    bounds = connection.execute(
        sa.text(
            """
            SELECT min(e.at), max(e.at)
            FROM procrastinate_events e
            WHERE e.at IS NOT NULL
            """
        )
    ).one()

    min_at = bounds[0]
    max_at = bounds[1]
    if min_at is None or max_at is None:
        return 0

    if min_at.tzinfo is None:
        min_at = min_at.replace(tzinfo=dt.UTC)
    if max_at.tzinfo is None:
        max_at = max_at.replace(tzinfo=dt.UTC)

    first_day = _bucket(min_at)
    last_day = _bucket(max_at)

    job_states: dict[int, str] = defaultdict(lambda: "todo")
    job_task_names: dict[int, str] = {}

    snapshots = sa.table(
        "task_monitoring_snapshots",
        sa.column("id", sa.Integer()),
        sa.column("captured_at", sa.DateTime(timezone=True)),
        sa.column("scheduled_at", sa.DateTime(timezone=True)),
        sa.column("github_run_id", sa.BigInteger()),
        sa.column("retention_days", sa.Integer()),
        sa.column("source", sa.String()),
        sa.column("worker_queue", sa.String()),
    )
    status_counts = sa.table(
        "task_status_counts",
        sa.column("snapshot_id", sa.Integer()),
        sa.column("task_name", sa.String()),
        sa.column("status", sa.String()),
        sa.column("count", sa.Integer()),
    )

    snapshot_count = 0
    current_day = first_day

    def insert_snapshot(bucket: dt.datetime) -> None:
        nonlocal snapshot_count

        grouped_counts: dict[tuple[str, str], int] = defaultdict(int)
        for job_id, state in job_states.items():
            task_name = job_task_names.get(job_id)
            if task_name is not None:
                grouped_counts[(task_name, state)] += 1

        snapshot_result = connection.execute(
            snapshots.insert()
            .values(
                captured_at=bucket,
                scheduled_at=None,
                github_run_id=int(bucket.timestamp()),
                retention_days=snapshot_count + 1,
                source="backfill",
                worker_queue=None,
            )
            .returning(snapshots.c.id)
        )
        snapshot_id_row = snapshot_result.fetchone()
        if snapshot_id_row is None:
            raise RuntimeError("Failed to insert task monitoring backfill snapshot")

        snapshot_id = int(snapshot_id_row[0])
        for (task_name, status), count in sorted(grouped_counts.items()):
            if count <= 0:
                continue

            connection.execute(
                status_counts.insert().values(
                    snapshot_id=snapshot_id,
                    task_name=task_name,
                    status=status,
                    count=count,
                )
            )

        snapshot_count += 1
        logger.info(f"Inserted task status backfill snapshot for {bucket.date().isoformat()}")

    after_event_id = 0
    while True:
        event_rows = connection.execute(
            sa.text(
                """
                SELECT e.id, j.id, j.task_name, e.type::text, e.at
                FROM procrastinate_jobs j
                JOIN procrastinate_events e ON e.job_id = j.id
                WHERE e.at IS NOT NULL
                  AND e.id > :after_event_id
                ORDER BY e.at, e.id, j.id
                LIMIT :page_size
                """
            ),
            {
                "after_event_id": after_event_id,
                "page_size": EVENT_PAGE_SIZE,
            },
        ).fetchall()
        if not event_rows:
            break

        for _event_id, job_id, task_name, event_type, event_at in event_rows:
            timestamp = event_at
            if timestamp.tzinfo is None:
                timestamp = timestamp.replace(tzinfo=dt.UTC)

            event_day = _bucket(timestamp)
            while current_day < event_day:
                insert_snapshot(current_day)
                current_day += dt.timedelta(days=1)

            job_states[int(job_id)] = _apply_event(
                job_states[int(job_id)],
                str(event_type),
            )
            job_task_names[int(job_id)] = _normalize_task_name(str(task_name))

        after_event_id = int(event_rows[-1][0])

    while current_day <= last_day:
        insert_snapshot(current_day)
        current_day += dt.timedelta(days=1)

    return snapshot_count


def upgrade() -> None:
    """Delete prior backfill data and replay retained event history."""
    connection = op.get_bind()
    assert isinstance(connection, sa.Connection)
    _delete_backfill_rows(connection)
    _backfill_task_status_counts(connection)


def downgrade() -> None:
    """Delete all task monitoring backfill data."""
    connection = op.get_bind()
    assert isinstance(connection, sa.Connection)
    _delete_backfill_rows(connection)
