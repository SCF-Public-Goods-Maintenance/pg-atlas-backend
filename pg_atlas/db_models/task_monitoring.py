"""
Task queue monitoring snapshots.

SPDX-FileCopyrightText: 2026 PG Atlas contributors
SPDX-License-Identifier: MPL-2.0
"""

from __future__ import annotations

import datetime as dt
from typing import Literal

from sqlalchemy import BigInteger, CheckConstraint, DateTime, ForeignKey, Index, Integer, String, UniqueConstraint, func
from sqlalchemy.orm import Mapped, mapped_column

from pg_atlas.db_models.base import PgBase, intpk

TaskMonitoringSnapshotSource = Literal["periodic", "start", "exit", "manual", "backfill"]


class TaskMonitoringSnapshot(PgBase):
    """One consistent observation of task and application row counts."""

    __tablename__ = "task_monitoring_snapshots"
    __table_args__ = (CheckConstraint("retention_days > 0", name="ck_task_monitoring_snapshots_retention_days"),)

    id: Mapped[intpk] = mapped_column(init=False)
    captured_at: Mapped[dt.datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        init=False,
    )
    scheduled_at: Mapped[dt.datetime | None] = mapped_column(DateTime(timezone=True))
    github_run_id: Mapped[int] = mapped_column(BigInteger)
    retention_days: Mapped[int] = mapped_column(Integer)
    source: Mapped[TaskMonitoringSnapshotSource] = mapped_column(String(16))
    worker_queue: Mapped[str | None] = mapped_column(String(128), default=None)


idx_task_monitoring_snapshots_captured_at = Index(
    "ix_task_monitoring_snapshots_captured_at",
    TaskMonitoringSnapshot.captured_at,
)


class TaskStatusCount(PgBase):
    """A sparse task-name/status count for one monitoring snapshot."""

    __tablename__ = "task_status_counts"
    __table_args__ = (
        UniqueConstraint("snapshot_id", "task_name", "status", name="uq_task_status_counts_snapshot_task_status"),
        CheckConstraint("count > 0", name="ck_task_status_counts_positive"),
    )

    id: Mapped[intpk] = mapped_column(init=False)
    snapshot_id: Mapped[int] = mapped_column(
        ForeignKey("task_monitoring_snapshots.id", ondelete="CASCADE"),
    )
    task_name: Mapped[str] = mapped_column(String(128))
    status: Mapped[str] = mapped_column(String(32))
    count: Mapped[int] = mapped_column(Integer)


class GroupedRowCount(PgBase):
    """A table or table/group row count for one monitoring snapshot."""

    __tablename__ = "grouped_row_counts"
    __table_args__ = (CheckConstraint("row_count >= 0", name="ck_grouped_row_counts_non_negative"),)

    id: Mapped[intpk] = mapped_column(init=False)
    snapshot_id: Mapped[int] = mapped_column(
        ForeignKey("task_monitoring_snapshots.id", ondelete="CASCADE"),
    )
    table_name: Mapped[str] = mapped_column(String(128))
    group: Mapped[str | None] = mapped_column(String(128))
    row_count: Mapped[int] = mapped_column(Integer)


Index(
    "uq_grouped_row_counts_snapshot_table_group",
    GroupedRowCount.snapshot_id,
    GroupedRowCount.table_name,
    GroupedRowCount.group,
    unique=True,
    postgresql_where=GroupedRowCount.group.is_not(None),
)

Index(
    "uq_grouped_row_counts_snapshot_table",
    GroupedRowCount.snapshot_id,
    GroupedRowCount.table_name,
    unique=True,
    postgresql_where=GroupedRowCount.group.is_(None),
)
