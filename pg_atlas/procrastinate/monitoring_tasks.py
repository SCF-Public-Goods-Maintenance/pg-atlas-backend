"""
Task queue and application table monitoring snapshots.

SPDX-FileCopyrightText: 2026 PG Atlas contributors
SPDX-License-Identifier: MPL-2.0
"""

from __future__ import annotations

import datetime as dt
import os

from procrastinate import job_context
from sqlalchemy import func, select, text
from sqlalchemy.orm import InstrumentedAttribute

from pg_atlas.config import settings
from pg_atlas.db_models.base import PgBase
from pg_atlas.db_models.contributed_to import ContributedTo
from pg_atlas.db_models.contributor import Contributor
from pg_atlas.db_models.depends_on import DependsOn
from pg_atlas.db_models.gitlog_artifact import GitLogArtifact
from pg_atlas.db_models.repo_vertex import ExternalRepo, RedirectVertex, Repo
from pg_atlas.db_models.sbom_submission import SbomSubmission
from pg_atlas.db_models.session import get_session_factory
from pg_atlas.db_models.task_monitoring import (
    GroupedRowCount,
    TaskMonitoringSnapshot,
    TaskMonitoringSnapshotSource,
    TaskStatusCount,
)
from pg_atlas.procrastinate.app import app

TASK_NAME_PREFIX = "pg_atlas.procrastinate.tasks."


def normalize_task_name(task_name: str) -> str:
    """Return a short task name and merge old/full names with their aliases."""
    return task_name.removeprefix(TASK_NAME_PREFIX)


def _github_run_id(captured_at: dt.datetime) -> int:
    """Return the GitHub run ID, or a timestamp fallback for local runs."""
    raw_run_id = os.environ.get("GITHUB_RUN_ID", "")
    if raw_run_id.isdigit():
        return int(raw_run_id)

    return int(captured_at.timestamp())


async def capture_task_monitoring_snapshot(
    *,
    scheduled_at: dt.datetime | None,
    source: TaskMonitoringSnapshotSource,
    worker_queue: str | None,
) -> TaskMonitoringSnapshot:
    """
    Capture task status and grouped application row counts in one transaction.
    """
    captured_at = dt.datetime.now(dt.UTC)
    github_run_id = _github_run_id(captured_at)
    retention_days = settings.PROCRASTINATE_JOB_RETENTION_DAYS

    factory = get_session_factory()
    async with factory() as session:
        snapshot = TaskMonitoringSnapshot(
            scheduled_at=scheduled_at,
            github_run_id=github_run_id,
            retention_days=retention_days,
            source=source,
            worker_queue=worker_queue,
        )
        session.add(snapshot)
        await session.flush()

        task_result = await session.execute(
            text(
                """
                SELECT task_name, status::text AS status, count(*) AS row_count
                FROM procrastinate_jobs
                GROUP BY task_name, status
                ORDER BY task_name, status
                """
            )
        )

        status_counts: dict[tuple[str, str], int] = {}
        for row in task_result:
            count = int(row.row_count)
            if count > 0:
                task_name = normalize_task_name(str(row.task_name))
                key = (task_name, str(row.status))
                status_counts[key] = status_counts.get(key, 0) + count

        for (task_name, status), count in status_counts.items():
            session.add(
                TaskStatusCount(
                    snapshot_id=snapshot.id,
                    task_name=task_name,
                    status=status,
                    count=count,
                )
            )

        if source == "periodic":
            table_counts = ()
        else:
            table_counts: tuple[
                tuple[type[PgBase], InstrumentedAttribute[object] | None],
                ...,
            ] = (
                (ContributedTo, None),
                (Contributor, None),
                (DependsOn, DependsOn.confidence),
                (GitLogArtifact, GitLogArtifact.status),
                (Repo, Repo.visibility),
                (ExternalRepo, None),
                (RedirectVertex, RedirectVertex.predicate),
                (SbomSubmission, SbomSubmission.status),
            )

        for table, group_attribute in table_counts:
            table_name = table.__tablename__
            if not isinstance(table_name, str):
                raise ValueError("Monitoring table must declare a table name")

            if group_attribute is None:
                result = await session.execute(select(func.count()).select_from(table))
                row_count = int(result.scalar_one())
                session.add(
                    GroupedRowCount(
                        snapshot_id=snapshot.id,
                        table_name=table_name,
                        group=None,
                        row_count=row_count,
                    )
                )
            else:
                result = await session.execute(
                    select(group_attribute, func.count()).select_from(table).group_by(group_attribute)
                )
                for group_value, row_count in result:
                    if hasattr(group_value, "value"):
                        group = str(group_value.value)
                    else:
                        group = str(group_value)

                    session.add(
                        GroupedRowCount(
                            snapshot_id=snapshot.id,
                            table_name=table_name,
                            group=group,
                            row_count=int(row_count),
                        )
                    )

        await session.commit()

        return snapshot


@app.periodic(cron="* * * * *")
@app.task(
    name="snapshot_task_monitoring",
    queue="task-monitoring",
    queueing_lock="task_monitoring_snapshot",
    priority=3,
)
async def snapshot_task_monitoring(timestamp: int) -> None:
    """Take one best-effort per-minute task and application table snapshot."""
    await capture_task_monitoring_snapshot(
        scheduled_at=dt.datetime.fromtimestamp(timestamp, tz=dt.UTC),
        source="periodic",
        worker_queue=None,
    )


@app.periodic(cron="0 * * * *")
@app.task(
    name="remove_old_jobs",
    queue="task-monitoring",
    queueing_lock="remove_old_jobs",
    pass_context=True,
    priority=2,
)
async def remove_old_jobs(context: job_context.JobContext, timestamp: int) -> None:
    """Trim terminal Procrastinate jobs after the configured retention window."""
    await context.app.job_manager.delete_old_jobs(
        nb_hours=24 * settings.PROCRASTINATE_JOB_RETENTION_DAYS,
        queue=None,
        include_failed=True,
        include_cancelled=True,
        include_aborted=True,
    )
