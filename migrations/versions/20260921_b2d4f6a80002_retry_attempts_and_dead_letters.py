"""record retry attempt on claims; dead_letters table for DLQ inspection and replay

Revision ID: b2d4f6a80002
Revises: a1c3e5f70001
Create Date: 2026-09-21 10:00:00
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "b2d4f6a80002"
down_revision: str | None = "a1c3e5f70001"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    # A constant server default is a metadata-only change on Postgres 11+: no table rewrite.
    op.add_column("claims", sa.Column("attempt", sa.SmallInteger, nullable=False, server_default="0"))
    op.create_table(
        "dead_letters",
        sa.Column("id", sa.BigInteger, sa.Identity(), primary_key=True),
        sa.Column("source_topic", sa.Text, nullable=False),
        sa.Column("source_partition", sa.Integer, nullable=False),
        sa.Column("source_offset", sa.BigInteger, nullable=False),
        sa.Column("key", sa.LargeBinary),
        sa.Column("payload", sa.LargeBinary, nullable=False),
        sa.Column("error", sa.Text, nullable=False),
        sa.Column("attempts", sa.SmallInteger, nullable=False, server_default="0"),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
        sa.Column("replayed_at", sa.DateTime(timezone=True)),
    )
    op.create_index(
        "ix_dead_letters_pending", "dead_letters", ["id"], postgresql_where=sa.text("replayed_at IS NULL")
    )


def downgrade() -> None:
    op.drop_table("dead_letters")
    op.drop_column("claims", "attempt")
