"""index for duplicate-service detection, built without blocking writes

Revision ID: c3e5a7b90003
Revises: b2d4f6a80002
Create Date: 2026-09-23 10:00:00
"""

from collections.abc import Sequence

from alembic import op

revision: str = "c3e5a7b90003"
down_revision: str | None = "b2d4f6a80002"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    # Every claim runs this lookup, so it needs an index. claims is written continuously, and a
    # plain CREATE INDEX holds a SHARE lock that blocks all inserts until it finishes.
    # CONCURRENTLY doesn't block writes, but it can't run inside a transaction, hence the
    # autocommit block.
    with op.get_context().autocommit_block():
        op.create_index(
            "ix_claims_service_fingerprint",
            "claims",
            ["member_id", "provider_id", "procedure_code", "service_date"],
            postgresql_concurrently=True,
            if_not_exists=True,
        )


def downgrade() -> None:
    with op.get_context().autocommit_block():
        op.drop_index("ix_claims_service_fingerprint", "claims", postgresql_concurrently=True, if_exists=True)
