"""Add task queue monitoring snapshot tables.

Revision ID: 7b8c1d2e3f4a
Revises: dae6bc410b32
Create Date: 2026-12-29 12:24:00
"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op

revision = "7b8c1d2e3f4a"
down_revision = "dae6bc410b32"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """Create task monitoring snapshot tables."""
    op.create_table(
        "task_monitoring_snapshots",
        sa.Column("id", sa.Integer(), primary_key=True),
        sa.Column("captured_at", sa.DateTime(timezone=True), server_default=sa.text("now()"), nullable=False),
        sa.Column("scheduled_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("github_run_id", sa.BigInteger(), nullable=False),
        sa.Column("retention_days", sa.Integer(), nullable=False),
        sa.Column("source", sa.String(length=16), nullable=False),
        sa.Column("worker_queue", sa.String(length=128), nullable=True),
        sa.CheckConstraint(
            "retention_days > 0",
            name="ck_task_monitoring_snapshots_retention_days",
        ),
    )
    op.create_index(
        "ix_task_monitoring_snapshots_captured_at",
        "task_monitoring_snapshots",
        ["captured_at"],
    )

    op.create_table(
        "task_status_counts",
        sa.Column("id", sa.Integer(), primary_key=True),
        sa.Column(
            "snapshot_id",
            sa.Integer(),
            sa.ForeignKey("task_monitoring_snapshots.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column("task_name", sa.String(length=128), nullable=False),
        sa.Column("status", sa.String(length=32), nullable=False),
        sa.Column("count", sa.Integer(), nullable=False),
        sa.CheckConstraint("count > 0", name="ck_task_status_counts_positive"),
        sa.UniqueConstraint(
            "snapshot_id",
            "task_name",
            "status",
            name="uq_task_status_counts_snapshot_task_status",
        ),
    )

    op.create_table(
        "grouped_row_counts",
        sa.Column("id", sa.Integer(), primary_key=True),
        sa.Column(
            "snapshot_id",
            sa.Integer(),
            sa.ForeignKey("task_monitoring_snapshots.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column("table_name", sa.String(length=128), nullable=False),
        sa.Column("group", sa.String(length=128), nullable=True),
        sa.Column("row_count", sa.Integer(), nullable=False),
        sa.CheckConstraint("row_count >= 0", name="ck_grouped_row_counts_non_negative"),
    )
    op.create_index(
        "uq_grouped_row_counts_snapshot_table_group",
        "grouped_row_counts",
        ["snapshot_id", "table_name", "group"],
        unique=True,
        postgresql_where=sa.text('"group" IS NOT NULL'),
    )
    op.create_index(
        "uq_grouped_row_counts_snapshot_table",
        "grouped_row_counts",
        ["snapshot_id", "table_name"],
        unique=True,
        postgresql_where=sa.text('"group" IS NULL'),
    )


def downgrade() -> None:
    """Drop task monitoring snapshot tables."""
    op.drop_table("grouped_row_counts")
    op.drop_table("task_status_counts")
    op.drop_index(
        "ix_task_monitoring_snapshots_captured_at",
        table_name="task_monitoring_snapshots",
    )
    op.drop_table("task_monitoring_snapshots")
