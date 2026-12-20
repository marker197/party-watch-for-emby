"""Add manually_watched column to universe_items.

Revision ID: 016_universe_manually_watched
Revises: 015_simkl_v2_consolidate
"""

from alembic import op
import sqlalchemy as sa
from sqlalchemy import inspect as sa_inspect


revision = "016_universe_manually_watched"
down_revision = "015_simkl_v2_consolidate"
branch_labels = None
depends_on = None


def upgrade():
    bind = op.get_bind()
    inspector = sa_inspect(bind)
    cols = [c["name"] for c in inspector.get_columns("universe_items")]
    if "manually_watched" not in cols:
        op.add_column(
            "universe_items",
            sa.Column("manually_watched", sa.Boolean(), server_default="0", nullable=True),
        )


def downgrade():
    bind = op.get_bind()
    inspector = sa_inspect(bind)
    cols = [c["name"] for c in inspector.get_columns("universe_items")]
    if "manually_watched" in cols:
        op.drop_column("universe_items", "manually_watched")
