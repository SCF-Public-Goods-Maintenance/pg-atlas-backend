"""lowercase sbom repository claim index

Revision ID: 9cafeedc60ca
Revises: 5c2d3e4f5a6b
Create Date: 2026-12-24 15:38:09.042329+00:00

"""

from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op

# revision identifiers, used by Alembic.
revision: str = "9cafeedc60ca"
down_revision: Union[str, Sequence[str], None] = "5c2d3e4f5a6b"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    """Upgrade schema."""
    op.drop_index(op.f("ix_sbom_submissions_repository_claim"), table_name="sbom_submissions")
    op.create_index(
        "ix_sbom_submissions_repository_claim_lower",
        "sbom_submissions",
        [sa.literal_column("lower(repository_claim)")],
        unique=False,
    )


def downgrade() -> None:
    """Downgrade schema."""
    op.drop_index("ix_sbom_submissions_repository_claim_lower", table_name="sbom_submissions")
    op.create_index(op.f("ix_sbom_submissions_repository_claim"), "sbom_submissions", ["repository_claim"], unique=False)
