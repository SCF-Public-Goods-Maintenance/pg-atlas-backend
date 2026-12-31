"""
Tests for task queue monitoring PoC tasks and ORM models.

SPDX-FileCopyrightText: 2026 PG Atlas contributors
SPDX-License-Identifier: MPL-2.0
"""

from __future__ import annotations

import datetime as dt
from types import SimpleNamespace
from typing import Any

import pytest

from pg_atlas.config import settings
from pg_atlas.db_models.task_monitoring import (
    GroupedRowCount,
    TaskMonitoringSnapshot,
    TaskStatusCount,
)
from pg_atlas.procrastinate.app import app
from pg_atlas.procrastinate.monitoring_tasks import (
    _github_run_id,
    capture_task_monitoring_snapshot,
    normalize_task_name,
    remove_old_jobs,
    snapshot_task_monitoring,
)


def test_monitoring_tasks_are_periodic_and_registered() -> None:
    """The snapshot and trimming tasks are both registered as periodic tasks."""
    assert ("snapshot_task_monitoring", "") in app.periodic_registry.periodic_tasks  # pyright: ignore[reportUnknownMemberType]
    assert ("remove_old_jobs", "") in app.periodic_registry.periodic_tasks  # pyright: ignore[reportUnknownMemberType]
    assert snapshot_task_monitoring.name == "snapshot_task_monitoring"
    assert remove_old_jobs.name == "remove_old_jobs"


def test_task_name_aliases_are_normalized() -> None:
    """Old fully qualified task names become short task names."""
    assert normalize_task_name("process_sbom_submission") == "process_sbom_submission"
    assert normalize_task_name("pg_atlas.procrastinate.tasks.process_sbom_submission") == "process_sbom_submission"


def test_github_run_id_uses_environment_or_timestamp(monkeypatch: pytest.MonkeyPatch) -> None:
    """GitHub runs use their run ID; local runs use a timestamp fallback."""
    captured_at = dt.datetime(2026, 12, 29, 12, 23, 55, tzinfo=dt.UTC)
    monkeypatch.setenv("GITHUB_RUN_ID", "123456789")
    assert _github_run_id(captured_at) == 123456789

    monkeypatch.delenv("GITHUB_RUN_ID")
    assert _github_run_id(captured_at) == int(captured_at.timestamp())


@pytest.mark.asyncio
async def test_remove_old_jobs_uses_retention_and_terminal_statuses(mocker: Any) -> None:
    """Hourly trimming removes terminal jobs beyond the configured retention window."""
    delete_old_jobs = mocker.AsyncMock()
    context = mocker.MagicMock()
    context.app.job_manager.delete_old_jobs = delete_old_jobs
    mocker.patch.object(settings, "PROCRASTINATE_JOB_RETENTION_DAYS", 84)

    await remove_old_jobs.func(context, timestamp=1767000000)

    delete_old_jobs.assert_awaited_once_with(
        nb_hours=24 * 84,
        queue=None,
        include_failed=True,
        include_cancelled=True,
        include_aborted=True,
    )


class _UngroupedResult:
    def __init__(self, row_count: int) -> None:
        self._row_count = row_count

    def one(self) -> SimpleNamespace:
        return SimpleNamespace(row_count=self._row_count)

    def scalar_one(self) -> int:
        return self._row_count


@pytest.mark.asyncio
async def test_snapshot_is_sparse_and_attaches_all_grouped_counts(mocker: Any) -> None:
    """A snapshot stores positive task statuses and grouped application row counts."""
    session = mocker.MagicMock()
    session.flush = mocker.AsyncMock()
    session.commit = mocker.AsyncMock()

    def record_added(item: object) -> None:
        if isinstance(item, TaskMonitoringSnapshot):
            item.id = 41

    session.add = mocker.MagicMock(side_effect=record_added)

    execute_results: list[Any] = [
        [
            SimpleNamespace(task_name="process_sbom_submission", status="todo", row_count=0),
            SimpleNamespace(task_name="process_sbom_submission", status="succeeded", row_count=7),
            SimpleNamespace(
                task_name="pg_atlas.procrastinate.tasks.process_sbom_submission",
                status="succeeded",
                row_count=3,
            ),
        ],
        _UngroupedResult(3),
        _UngroupedResult(11),
        [("verified-sbom", 5)],
        [("processed", 4)],
        [("public", 6)],
        _UngroupedResult(2),
        [("fork-of", 1)],
        [("pending", 8)],
    ]
    session.execute = mocker.AsyncMock(side_effect=execute_results)

    session_context = mocker.MagicMock()
    session_context.__aenter__ = mocker.AsyncMock(return_value=session)
    session_context.__aexit__ = mocker.AsyncMock(return_value=None)
    factory = mocker.MagicMock(return_value=session_context)
    mocker.patch(
        "pg_atlas.procrastinate.monitoring_tasks.get_session_factory",
        return_value=factory,
    )

    snapshot = await capture_task_monitoring_snapshot(
        scheduled_at=None,
        source="start",
        worker_queue="sbom",
    )

    assert snapshot.source == "start"
    assert snapshot.worker_queue == "sbom"
    assert snapshot.github_run_id > 0

    added_items = [call.args[0] for call in session.add.call_args_list]
    task_counts = [item for item in added_items if isinstance(item, TaskStatusCount)]
    grouped_counts = [item for item in added_items if isinstance(item, GroupedRowCount)]

    assert task_counts == [
        TaskStatusCount(
            snapshot_id=41,
            task_name="process_sbom_submission",
            status="succeeded",
            count=10,
        )
    ]
    assert len(grouped_counts) == 8
    assert sum(item.row_count for item in grouped_counts) == 40


@pytest.mark.asyncio
async def test_periodic_snapshot_skips_grouped_row_counts(mocker: Any) -> None:
    """Periodic snapshots keep task status counts but do not query application tables."""
    session = mocker.MagicMock()
    session.flush = mocker.AsyncMock()
    session.commit = mocker.AsyncMock()

    def record_added(item: object) -> None:
        if isinstance(item, TaskMonitoringSnapshot):
            item.id = 42

    session.add = mocker.MagicMock(side_effect=record_added)
    session.execute = mocker.AsyncMock(
        return_value=[
            SimpleNamespace(
                task_name="pg_atlas.procrastinate.tasks.process_sbom_submission",
                status="todo",
                row_count=4,
            )
        ]
    )

    session_context = mocker.MagicMock()
    session_context.__aenter__ = mocker.AsyncMock(return_value=session)
    session_context.__aexit__ = mocker.AsyncMock(return_value=None)
    factory = mocker.MagicMock(return_value=session_context)
    mocker.patch(
        "pg_atlas.procrastinate.monitoring_tasks.get_session_factory",
        return_value=factory,
    )

    scheduled_at = dt.datetime(2026, 12, 31, 9, 51, tzinfo=dt.UTC)
    snapshot = await capture_task_monitoring_snapshot(
        scheduled_at=scheduled_at,
        source="periodic",
        worker_queue=None,
    )

    assert snapshot.source == "periodic"
    assert session.execute.await_count == 1

    added_items = [call.args[0] for call in session.add.call_args_list]
    task_counts = [item for item in added_items if isinstance(item, TaskStatusCount)]
    grouped_counts = [item for item in added_items if isinstance(item, GroupedRowCount)]

    assert task_counts == [
        TaskStatusCount(
            snapshot_id=42,
            task_name="process_sbom_submission",
            status="todo",
            count=4,
        )
    ]
    assert grouped_counts == []
