from datetime import date, datetime
from uuid import UUID

from sqlalchemy import (
    BigInteger,
    Date,
    DateTime,
    ForeignKey,
    Index,
    Integer,
    LargeBinary,
    SmallInteger,
    Text,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import ARRAY, JSONB
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column


class Base(DeclarativeBase):
    pass


class PlanRow(Base):
    __tablename__ = "plans"

    id: Mapped[str] = mapped_column(Text, primary_key=True)
    deductible_cents: Mapped[int] = mapped_column(BigInteger)
    coinsurance_pct: Mapped[int] = mapped_column(SmallInteger)
    oop_max_cents: Mapped[int] = mapped_column(BigInteger)
    fee_schedule: Mapped[dict[str, int]] = mapped_column(JSONB)
    prior_auth_codes: Mapped[list[str]] = mapped_column(ARRAY(Text), server_default="{}")


class MemberRow(Base):
    __tablename__ = "members"

    id: Mapped[str] = mapped_column(Text, primary_key=True)
    plan_id: Mapped[str] = mapped_column(ForeignKey("plans.id"))
    coverage_start: Mapped[date] = mapped_column(Date)
    coverage_end: Mapped[date | None] = mapped_column(Date)


class AccumulatorRow(Base):
    """Per member, per plan year: how much deductible and out-of-pocket has been used."""

    __tablename__ = "accumulators"

    member_id: Mapped[str] = mapped_column(ForeignKey("members.id"), primary_key=True)
    plan_year: Mapped[int] = mapped_column(Integer, primary_key=True)
    deductible_met_cents: Mapped[int] = mapped_column(BigInteger, default=0)
    oop_met_cents: Mapped[int] = mapped_column(BigInteger, default=0)


class ClaimRow(Base):
    """One adjudicated claim. The primary key doubles as the consumer's idempotency record:
    a redelivered event finds its row and re-emits the stored decision instead of re-applying it."""

    __tablename__ = "claims"
    __table_args__ = (
        Index("ix_claims_service_fingerprint", "member_id", "provider_id", "procedure_code", "service_date"),
    )

    id: Mapped[UUID] = mapped_column(primary_key=True)
    member_id: Mapped[str] = mapped_column(Text)
    provider_id: Mapped[str] = mapped_column(Text)
    external_claim_id: Mapped[str] = mapped_column(Text)
    procedure_code: Mapped[str] = mapped_column(Text)
    service_date: Mapped[date] = mapped_column(Date)
    billed_cents: Mapped[int] = mapped_column(BigInteger)
    status: Mapped[str] = mapped_column(Text)
    reason: Mapped[str | None] = mapped_column(Text)
    allowed_cents: Mapped[int] = mapped_column(BigInteger, default=0)
    member_owes_cents: Mapped[int] = mapped_column(BigInteger, default=0)
    plan_pays_cents: Mapped[int] = mapped_column(BigInteger, default=0)
    submitted_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    adjudicated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    attempt: Mapped[int] = mapped_column(SmallInteger, default=0)


class DeadLetterRow(Base):
    __tablename__ = "dead_letters"
    __table_args__ = (Index("ix_dead_letters_pending", "id", postgresql_where=text("replayed_at IS NULL")),)

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    source_topic: Mapped[str] = mapped_column(Text)
    source_partition: Mapped[int] = mapped_column(Integer)
    source_offset: Mapped[int] = mapped_column(BigInteger)
    key: Mapped[bytes | None] = mapped_column(LargeBinary)
    payload: Mapped[bytes] = mapped_column(LargeBinary)
    error: Mapped[str] = mapped_column(Text)
    attempts: Mapped[int] = mapped_column(SmallInteger, default=0)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    replayed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
