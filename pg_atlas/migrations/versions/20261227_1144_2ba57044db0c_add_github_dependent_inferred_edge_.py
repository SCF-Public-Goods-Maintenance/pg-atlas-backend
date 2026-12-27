"""add github dependent inferred edge retirement marker

Revision ID: 2ba57044db0c
Revises: 9cafeedc60ca
Create Date: 2026-12-27 11:44:19.989819+00:00

"""

from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op

# revision identifiers, used by Alembic.
revision: str = "2ba57044db0c"
down_revision: Union[str, Sequence[str], None] = "9cafeedc60ca"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    """Upgrade schema."""
    op.add_column(
        "github_dependent_observations", sa.Column("inferred_edge_retired_at", sa.DateTime(timezone=True), nullable=True)
    )


def downgrade() -> None:
    """Downgrade schema."""
    op.drop_column("github_dependent_observations", "inferred_edge_retired_at")
