"""Applies one ClaimSubmitted event to Postgres. Called inside the batch transaction."""

import random
from dataclasses import dataclass, field
from datetime import UTC, datetime
from uuid import UUID

from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.orm import Session

from claimstream import rules
from claimstream.events import ClaimAdjudicated, ClaimSubmitted
from claimstream.models import AccumulatorRow, ClaimRow, MemberRow, PlanRow


class TransientError(Exception):
    """Worth retrying later: a dependency timed out or was unavailable."""


@dataclass
class BatchCache:
    """Rows for a whole batch, loaded with one query per table instead of one per claim."""

    claims: dict[UUID, ClaimRow] = field(default_factory=dict)
    members: dict[str, MemberRow] = field(default_factory=dict)

    @classmethod
    def load(cls, session: Session, events: list[ClaimSubmitted]) -> "BatchCache":
        claim_ids = {e.claim_id for e in events}
        member_ids = {e.member_id for e in events}
        claims = session.scalars(select(ClaimRow).where(ClaimRow.id.in_(claim_ids)))
        members = session.scalars(select(MemberRow).where(MemberRow.id.in_(member_ids)))
        return cls({c.id: c for c in claims}, {m.id: m for m in members})


class ClaimProcessor:
    def __init__(self, eligibility_failure_rate: float = 0.0, rng: random.Random | None = None):
        self._failure_rate = eligibility_failure_rate
        self._rng = rng or random.Random()
        self._plans: dict[str, rules.Plan] = {}

    def process(
        self, session: Session, event: ClaimSubmitted, attempt: int = 0, cache: BatchCache | None = None
    ) -> ClaimAdjudicated:
        existing = cache.claims.get(event.claim_id) if cache else session.get(ClaimRow, event.claim_id)
        if existing is not None:
            # Redelivery (consumer crashed before committing its offset) or a provider resubmit:
            # the effect already happened, so re-emit the stored decision and change nothing.
            return to_event(existing)

        member_row = cache.members.get(event.member_id) if cache else session.get(MemberRow, event.member_id)
        if member_row is None:
            unknown = rules.Decision.deny(rules.Reason.UNKNOWN_MEMBER)
            return self._record(session, event, unknown, attempt, cache)

        self._check_eligibility_service(event)
        plan = self._plan(session, member_row.plan_id)

        if self._is_duplicate_service(session, event):
            return self._record(session, event, rules.Decision.deny(rules.Reason.DUPLICATE), attempt, cache)

        acc_row = self._lock_accumulator(session, event.member_id, event.service_date.year)
        decision, new_acc = rules.adjudicate(
            rules.ClaimLine(
                event.procedure_code, event.billed_cents, event.service_date, event.prior_auth_id
            ),
            rules.Member(
                member_row.id, member_row.plan_id, member_row.coverage_start, member_row.coverage_end
            ),
            plan,
            rules.Accumulator(acc_row.deductible_met_cents, acc_row.oop_met_cents),
        )
        acc_row.deductible_met_cents = new_acc.deductible_met_cents
        acc_row.oop_met_cents = new_acc.oop_met_cents
        return self._record(session, event, decision, attempt, cache)

    def _check_eligibility_service(self, event: ClaimSubmitted) -> None:
        # Stand-in for a call to an external eligibility/benefits service, which is the part of
        # adjudication that fails transiently in practice. The failure rate is configurable.
        if self._failure_rate and self._rng.random() < self._failure_rate:
            raise TransientError(f"eligibility service timeout for member {event.member_id}")

    def _plan(self, session: Session, plan_id: str) -> rules.Plan:
        # Plans change rarely (once a year); caching them saves a query per claim.
        if plan_id not in self._plans:
            row = session.get_one(PlanRow, plan_id)
            self._plans[plan_id] = rules.Plan(
                row.id,
                row.deductible_cents,
                row.coinsurance_pct,
                row.oop_max_cents,
                dict(row.fee_schedule),
                frozenset(row.prior_auth_codes),
            )
        return self._plans[plan_id]

    @staticmethod
    def _is_duplicate_service(session: Session, event: ClaimSubmitted) -> bool:
        """Same member, provider, procedure and date already billed under another claim id."""
        stmt = (
            select(ClaimRow.id)
            .where(
                ClaimRow.member_id == event.member_id,
                ClaimRow.provider_id == event.provider_id,
                ClaimRow.procedure_code == event.procedure_code,
                ClaimRow.service_date == event.service_date,
                ClaimRow.status != rules.Status.DENIED,
            )
            .limit(1)
        )
        return session.execute(stmt).first() is not None

    @staticmethod
    def _lock_accumulator(session: Session, member_id: str, year: int) -> AccumulatorRow:
        """Create-if-missing, row-lock and read the accumulator in one statement.

        ON CONFLICT DO UPDATE takes the row lock even though the update changes nothing, and
        RETURNING hands back the current values. Partitioning by member means one consumer owns a
        member's claims, so the lock is normally uncontended; it matters when the retry stage
        handles the same member at the same time.
        """
        stmt = insert(AccumulatorRow).values(
            member_id=member_id, plan_year=year, deductible_met_cents=0, oop_met_cents=0
        )
        stmt = stmt.on_conflict_do_update(
            index_elements=[AccumulatorRow.member_id, AccumulatorRow.plan_year],
            set_={"member_id": stmt.excluded.member_id},
        ).returning(AccumulatorRow)
        query = select(AccumulatorRow).from_statement(stmt)
        return session.scalars(query, execution_options={"populate_existing": True}).one()

    @staticmethod
    def _record(
        session: Session,
        event: ClaimSubmitted,
        decision: rules.Decision,
        attempt: int,
        cache: BatchCache | None = None,
    ) -> ClaimAdjudicated:
        row = ClaimRow(
            id=event.claim_id,
            member_id=event.member_id,
            provider_id=event.provider_id,
            external_claim_id=event.external_claim_id,
            procedure_code=event.procedure_code,
            service_date=event.service_date,
            billed_cents=event.billed_cents,
            status=decision.status.value,
            reason=decision.reason.value if decision.reason else None,
            allowed_cents=decision.allowed_cents,
            member_owes_cents=decision.member_owes_cents,
            plan_pays_cents=decision.plan_pays_cents,
            submitted_at=event.submitted_at,
            adjudicated_at=datetime.now(UTC),
            attempt=attempt,
        )
        session.add(row)
        session.flush()
        if cache is not None:
            cache.claims[row.id] = row  # a second copy later in the same batch is a redelivery
        return to_event(row)


def to_event(row: ClaimRow) -> ClaimAdjudicated:
    return ClaimAdjudicated(
        claim_id=row.id,
        member_id=row.member_id,
        status=row.status,
        reason=row.reason,
        allowed_cents=row.allowed_cents,
        member_owes_cents=row.member_owes_cents,
        plan_pays_cents=row.plan_pays_cents,
        submitted_at=row.submitted_at,
        adjudicated_at=row.adjudicated_at,
    )
