"""Add skipped SBOM submission status and supersession audit links.

Revision ID: 4b1c2d3e5f6a
Revises: 3e7285a8a619
Create Date: 2026-12-18 12:00:00.000000+00:00

"""

from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op

revision: str = "4b1c2d3e5f6a"
down_revision: Union[str, Sequence[str], None] = "3e7285a8a619"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    """Add the skipped status, replacement link, and lookup indexes."""

    op.execute("ALTER TYPE submission_status RENAME TO submission_status_old")
    op.execute("CREATE TYPE submission_status AS ENUM ('pending', 'processed', 'failed', 'skipped')")
    op.execute("ALTER TABLE sbom_submissions ALTER COLUMN status TYPE submission_status USING status::text::submission_status")
    op.execute("ALTER TABLE gitlog_artifacts ALTER COLUMN status TYPE submission_status USING status::text::submission_status")
    op.execute("DROP TYPE submission_status_old")

    bind = op.get_bind()
    gitlog_fk_exists = bind.execute(
        sa.text(
            """
            SELECT 1
            FROM pg_constraint
            WHERE conname = 'fk_gitlog_artifacts_repo_vertex_id_repo_vertices'
              AND conrelid = 'gitlog_artifacts'::regclass
            """
        )
    ).scalar_one_or_none()
    if gitlog_fk_exists is None:
        op.execute(
            "ALTER TABLE gitlog_artifacts "
            "ADD CONSTRAINT fk_gitlog_artifacts_repo_vertex_id_repo_vertices "
            "FOREIGN KEY (repo_vertex_id) REFERENCES repo_vertices(id) NOT VALID"
        )

    op.add_column(
        "sbom_submissions",
        sa.Column("replaced_by_submission_id", sa.Integer(), nullable=True),
    )
    op.create_unique_constraint(
        "uq_sbom_submissions_id_repository_claim",
        "sbom_submissions",
        ["id", "repository_claim"],
    )
    op.create_foreign_key(
        "fk_sbom_submissions_replaced_by_same_repository",
        "sbom_submissions",
        "sbom_submissions",
        ["replaced_by_submission_id", "repository_claim"],
        ["id", "repository_claim"],
        ondelete="RESTRICT",
    )
    op.create_check_constraint(
        "ck_sbom_submissions_replaced_by_not_self",
        "sbom_submissions",
        "replaced_by_submission_id IS NULL OR replaced_by_submission_id <> id",
    )

    op.create_index(
        "ix_sbom_submissions_repository_submitted",
        "sbom_submissions",
        ["repository_claim", "submitted_at", "id"],
    )
    op.create_index(
        "ix_sbom_submissions_repository_hash",
        "sbom_submissions",
        ["repository_claim", "sbom_content_hash"],
    )


def downgrade() -> None:
    """Remove skipped status, replacement links, and indexes."""

    bind = op.get_bind()
    #: set skipped to pending because we don't know if they'd process
    bind.execute(
        sa.text(
            """
            UPDATE sbom_submissions
            SET status = 'pending'
            WHERE status = 'skipped'
            """
        )
    )

    op.drop_index(
        "ix_sbom_submissions_repository_hash",
        table_name="sbom_submissions",
    )
    op.drop_index(
        "ix_sbom_submissions_repository_submitted",
        table_name="sbom_submissions",
    )
    op.drop_constraint(
        "ck_sbom_submissions_replaced_by_not_self",
        "sbom_submissions",
        type_="check",
    )
    op.drop_constraint(
        "fk_sbom_submissions_replaced_by_same_repository",
        "sbom_submissions",
        type_="foreignkey",
    )
    op.drop_constraint(
        "uq_sbom_submissions_id_repository_claim",
        "sbom_submissions",
        type_="unique",
    )
    op.drop_column("sbom_submissions", "replaced_by_submission_id")

    op.execute("ALTER TYPE submission_status RENAME TO submission_status_new")
    op.execute("CREATE TYPE submission_status AS ENUM ('pending', 'processed', 'failed')")
    op.execute("ALTER TABLE sbom_submissions ALTER COLUMN status TYPE submission_status USING status::text::submission_status")
    op.execute("ALTER TABLE gitlog_artifacts ALTER COLUMN status TYPE submission_status USING status::text::submission_status")
    op.execute("DROP TYPE submission_status_new")
