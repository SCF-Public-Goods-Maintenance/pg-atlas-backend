"""Index case-insensitive forge owner lookups on repository identities."""

import sqlalchemy as sa
from alembic import op

revision = "dae6bc410b32"
down_revision = "5c2d3e4f5a6b"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """Index the owner segment of pkg:forge/owner/repo."""
    op.create_index(
        "ix_repo_vertices_forge_owner_lower",
        "repo_vertices",
        [sa.text("lower(split_part(canonical_id, '/', 2))")],
    )


def downgrade() -> None:
    """Remove the forge owner index."""
    op.drop_index("ix_repo_vertices_forge_owner_lower", table_name="repo_vertices")
