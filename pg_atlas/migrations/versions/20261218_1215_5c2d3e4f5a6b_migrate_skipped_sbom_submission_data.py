"""Migrate redirect and historical duplicate SBOM submissions to skipped.

Revision ID: 5c2d3e4f5a6b
Revises: 4b1c2d3e5f6a
Create Date: 2026-12-18 12:15:00.000000+00:00

"""

import logging
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op

revision: str = "5c2d3e4f5a6b"
down_revision: Union[str, Sequence[str], None] = "4b1c2d3e5f6a"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None

logger = logging.getLogger("alembic.runtime.migration")


def upgrade() -> None:
    """Classify redirects and unambiguous historical duplicate submissions."""

    bind = op.get_bind()
    redirect_count = bind.execute(
        sa.text(
            """
            WITH changed AS (
                UPDATE sbom_submissions
                SET status = 'skipped'
                WHERE status = 'processed'
                  AND processed_at IS NULL
                RETURNING id
            )
            SELECT count(*) FROM changed
            """
        )
    ).scalar_one()
    logger.info(f"Migrated redirect submissions to skipped: count={redirect_count}")

    duplicate_count = bind.execute(
        sa.text(
            """
            WITH ordered AS (
                SELECT
                    id,
                    repository_claim,
                    sbom_content_hash,
                    status,
                    row_number() OVER (
                        PARTITION BY repository_claim, sbom_content_hash
                        ORDER BY submitted_at ASC, id ASC
                    ) AS submission_ordinal
                FROM sbom_submissions
            ),
            originals AS (
                SELECT id, repository_claim, sbom_content_hash
                FROM ordered
                WHERE submission_ordinal = 1
                  AND status != 'failed'
                  AND status != 'skipped'
            ),
            eligible_groups AS (
                SELECT repository_claim, sbom_content_hash
                FROM ordered
                GROUP BY repository_claim, sbom_content_hash
                HAVING count(*) > 1
                   AND bool_and(status IN ('pending', 'processed'))
            ),
            changed AS (
                UPDATE sbom_submissions AS duplicate
                SET status = 'skipped',
                    replaced_by_submission_id = original.id,
                    error_detail = NULL
                FROM ordered
                JOIN originals AS original
                  ON original.repository_claim = ordered.repository_claim
                 AND original.sbom_content_hash = ordered.sbom_content_hash
                JOIN eligible_groups AS eligible
                  ON eligible.repository_claim = ordered.repository_claim
                 AND eligible.sbom_content_hash = ordered.sbom_content_hash
                WHERE ordered.id = duplicate.id
                  AND ordered.submission_ordinal > 1
                  AND duplicate.status IN ('pending', 'processed')
                RETURNING duplicate.id
            )
            SELECT count(*) FROM changed
            """
        )
    ).scalar_one()
    logger.info(f"Migrated historical duplicate submissions to skipped: count={duplicate_count}")


def downgrade() -> None:
    """Restore the best-known pre-migration submission statuses."""

    bind = op.get_bind()
    bind.execute(
        sa.text(
            """
            UPDATE sbom_submissions AS duplicate
            SET
                status = original.status,
                replaced_by_submission_id = NULL
            FROM sbom_submissions AS original
            WHERE duplicate.replaced_by_submission_id = original.id
              AND duplicate.status = 'skipped'
            """
        )
    )
    bind.execute(
        sa.text(
            """
            UPDATE sbom_submissions
            SET status = 'processed'
            WHERE status = 'skipped'
              AND replaced_by_submission_id IS NULL
              AND processed_at IS NULL
            """
        )
    )
    bind.execute(
        sa.text(
            """
            UPDATE sbom_submissions
            SET status = 'pending',
                replaced_by_submission_id = NULL
            WHERE status = 'skipped'
            """
        )
    )
