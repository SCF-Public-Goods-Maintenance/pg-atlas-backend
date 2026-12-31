"""
Backfill sparse task status snapshots from retained Procrastinate event history.

Only task status counts are backfilled. Application table row counts remain
snapshot-only because those tables have no historical capture timestamps.

SPDX-FileCopyrightText: 2026 PG Atlas contributors
SPDX-License-Identifier: MPL-2.0
"""

from __future__ import annotations

import datetime as dt
from collections import defaultdict

import psycopg

from pg_atlas.config import settings
from pg_atlas.procrastinate.app import get_database_url

BACKFILL_START = dt.datetime(2026, 3, 1, tzinfo=dt.UTC)
TASK_NAME_PREFIX = "pg_atlas.procrastinate.tasks."


def _bucket(timestamp: dt.datetime) -> dt.datetime:
    """Round a timestamp down to the start of its minute."""
    return timestamp.replace(second=0, microsecond=0)


def normalize_task_name(task_name: str) -> str:
    """Remove the legacy task module prefix and preserve short task names."""
    return task_name.removeprefix(TASK_NAME_PREFIX)


def apply_event(state: str, event_type: str) -> str:
    """Map a Procrastinate event to the job status represented by that event."""
    if event_type in {"deferred", "deferred_for_retry", "retried"}:
        return "todo"
    if event_type == "started":
        return "doing"
    if event_type in {"failed", "succeeded", "cancelled", "aborted"}:
        return event_type

    return state


def backfill_task_status_counts() -> int:
    """
    Replay retained event history into sparse task status snapshots.

    Returns the number of backfilled snapshots.
    """
    dsn = get_database_url()
    with psycopg.connect(dsn) as connection:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                SELECT j.id, j.task_name, e.type::text, e.at
                FROM procrastinate_jobs j
                JOIN procrastinate_events e ON e.job_id = j.id
                WHERE e.at IS NOT NULL
                ORDER BY e.at, e.id, j.id
                """
            )
            event_rows = cursor.fetchall()

            job_states: dict[int, str] = defaultdict(lambda: "todo")
            job_task_names: dict[int, str] = {}
            buckets: dict[dt.datetime, list[tuple[int, str]]] = defaultdict(list)

            for job_id, task_name, event_type, event_at in event_rows:
                timestamp = event_at
                if timestamp.tzinfo is None:
                    timestamp = timestamp.replace(tzinfo=dt.UTC)

                job_task_names[int(job_id)] = normalize_task_name(str(task_name))
                buckets[_bucket(timestamp)].append((int(job_id), str(event_type)))

            cursor.execute(
                """
                DELETE FROM task_monitoring_snapshots
                WHERE source = 'backfill'
                """
            )

            snapshot_count = 0
            for bucket in sorted(buckets):
                if bucket < BACKFILL_START:
                    for job_id, event_type in buckets[bucket]:
                        job_states[job_id] = apply_event(job_states[job_id], event_type)

                    continue

                for job_id, event_type in buckets[bucket]:
                    job_states[job_id] = apply_event(job_states[job_id], event_type)

                status_counts: dict[tuple[str, str], int] = defaultdict(int)
                for job_id, state in job_states.items():
                    task_name = job_task_names.get(job_id)
                    if task_name is not None:
                        status_counts[(task_name, state)] += 1

                cursor.execute(
                    """
                    INSERT INTO task_monitoring_snapshots (
                        captured_at,
                        scheduled_at,
                        github_run_id,
                        retention_days,
                        source,
                        worker_queue
                    )
                    VALUES (%s, %s, %s, %s, 'backfill', NULL)
                    RETURNING id
                    """,
                    (
                        bucket,
                        bucket,
                        int(bucket.timestamp()),
                        settings.PROCRASTINATE_JOB_RETENTION_DAYS,
                    ),
                )
                snapshot_id_row = cursor.fetchone()
                if snapshot_id_row is None:
                    raise RuntimeError("Failed to insert task monitoring backfill snapshot")

                snapshot_id = int(snapshot_id_row[0])
                for (task_name, status), count in sorted(status_counts.items()):
                    if count <= 0:
                        continue

                    cursor.execute(
                        """
                        INSERT INTO task_status_counts (
                            snapshot_id,
                            task_name,
                            status,
                            count
                        )
                        VALUES (%s, %s, %s, %s)
                        """,
                        (snapshot_id, task_name, status, count),
                    )

                snapshot_count += 1

        connection.commit()

    return snapshot_count


def main() -> None:
    """Run the task status count backfill."""
    snapshot_count = backfill_task_status_counts()
    print(f"Backfilled {snapshot_count} task status snapshots")


if __name__ == "__main__":
    main()
