"""initial schema: plans, members, accumulators, claims

Revision ID: a1c3e5f70001
Revises:
Create Date: 2026-09-19 10:00:00
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "a1c3e5f70001"
down_revision: str | None = None
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "plans",
        sa.Column("id", sa.Text, primary_key=True),
        sa.Column("deductible_cents", sa.BigInteger, nullable=False),
        sa.Column("coinsurance_pct", sa.SmallInteger, nullable=False),
        sa.Column("oop_max_cents", sa.BigInteger, nullable=False),
        sa.Column("fee_schedule", postgresql.JSONB, nullable=False),
        sa.Column("prior_auth_codes", postgresql.ARRAY(sa.Text), nullable=False, server_default="{}"),
        sa.CheckConstraint("coinsurance_pct BETWEEN 0 AND 100", name="ck_plans_coinsurance_pct"),
    )
    op.create_table(
        "members",
        sa.Column("id", sa.Text, primary_key=True),
        sa.Column("plan_id", sa.Text, sa.ForeignKey("plans.id"), nullable=False),
        sa.Column("coverage_start", sa.Date, nullable=False),
        sa.Column("coverage_end", sa.Date),
    )
    op.create_table(
        "accumulators",
        sa.Column("member_id", sa.Text, sa.ForeignKey("members.id"), primary_key=True),
        sa.Column("plan_year", sa.Integer, primary_key=True),
        sa.Column("deductible_met_cents", sa.BigInteger, nullable=False, server_default="0"),
        sa.Column("oop_met_cents", sa.BigInteger, nullable=False, server_default="0"),
    )
    op.create_table(
        "claims",
        sa.Column("id", sa.Uuid, primary_key=True),
        sa.Column("member_id", sa.Text, nullable=False),
        sa.Column("provider_id", sa.Text, nullable=False),
        sa.Column("external_claim_id", sa.Text, nullable=False),
        sa.Column("procedure_code", sa.Text, nullable=False),
        sa.Column("service_date", sa.Date, nullable=False),
        sa.Column("billed_cents", sa.BigInteger, nullable=False),
        sa.Column("status", sa.Text, nullable=False),
        sa.Column("reason", sa.Text),
        sa.Column("allowed_cents", sa.BigInteger, nullable=False, server_default="0"),
        sa.Column("member_owes_cents", sa.BigInteger, nullable=False, server_default="0"),
        sa.Column("plan_pays_cents", sa.BigInteger, nullable=False, server_default="0"),
        sa.Column("submitted_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("adjudicated_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
        sa.CheckConstraint("status IN ('approved', 'denied', 'pended')", name="ck_claims_status"),
        sa.CheckConstraint("allowed_cents = member_owes_cents + plan_pays_cents", name="ck_claims_split"),
    )


def downgrade() -> None:
    op.drop_table("claims")
    op.drop_table("accumulators")
    op.drop_table("members")
    op.drop_table("plans")
