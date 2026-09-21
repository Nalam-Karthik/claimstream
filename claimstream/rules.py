"""Claim adjudication as a pure function: (claim, member, plan, accumulator) -> decision.

All money is integer cents. Nothing here touches the database or Kafka, so the whole benefit
calculation is unit-testable and deterministic, which matters when a redelivered message has to
reproduce the exact decision the first attempt made.
"""

from dataclasses import dataclass, replace
from datetime import date
from enum import StrEnum


class Status(StrEnum):
    APPROVED = "approved"
    DENIED = "denied"
    PENDED = "pended"


class Reason(StrEnum):
    NOT_ELIGIBLE = "not_eligible"
    NOT_COVERED = "not_covered"
    PRIOR_AUTH_REQUIRED = "prior_auth_required"
    DUPLICATE = "duplicate"
    UNKNOWN_MEMBER = "unknown_member"


@dataclass(frozen=True)
class Plan:
    id: str
    deductible_cents: int
    coinsurance_pct: int  # share the member pays after the deductible
    oop_max_cents: int  # out-of-pocket maximum per plan year
    fee_schedule: dict[str, int]  # procedure code -> max allowed amount
    prior_auth_codes: frozenset[str]


@dataclass(frozen=True)
class Member:
    id: str
    plan_id: str
    coverage_start: date
    coverage_end: date | None


@dataclass(frozen=True)
class Accumulator:
    deductible_met_cents: int = 0
    oop_met_cents: int = 0


@dataclass(frozen=True)
class ClaimLine:
    procedure_code: str
    billed_cents: int
    service_date: date
    prior_auth_id: str | None = None


@dataclass(frozen=True)
class Decision:
    status: Status
    reason: Reason | None = None
    allowed_cents: int = 0
    member_owes_cents: int = 0
    plan_pays_cents: int = 0

    @classmethod
    def deny(cls, reason: Reason) -> "Decision":
        return cls(Status.DENIED, reason)


def _pct(amount: int, pct: int) -> int:
    # Round half up, in integers, so results never drift with float representation.
    return (amount * pct + 50) // 100


def adjudicate(
    claim: ClaimLine, member: Member, plan: Plan, acc: Accumulator
) -> tuple[Decision, Accumulator]:
    """Return the decision and the member's accumulator after this claim."""
    if claim.service_date < member.coverage_start or (
        member.coverage_end is not None and claim.service_date > member.coverage_end
    ):
        return Decision.deny(Reason.NOT_ELIGIBLE), acc

    fee = plan.fee_schedule.get(claim.procedure_code)
    if fee is None:
        return Decision.deny(Reason.NOT_COVERED), acc

    if claim.procedure_code in plan.prior_auth_codes and not claim.prior_auth_id:
        return Decision(Status.PENDED, Reason.PRIOR_AUTH_REQUIRED), acc

    allowed = min(claim.billed_cents, fee)
    deductible_part = min(allowed, max(plan.deductible_cents - acc.deductible_met_cents, 0))
    coinsurance_part = _pct(allowed - deductible_part, plan.coinsurance_pct)
    oop_room = max(plan.oop_max_cents - acc.oop_met_cents, 0)
    member_owes = min(deductible_part + coinsurance_part, oop_room)

    decision = Decision(
        Status.APPROVED,
        allowed_cents=allowed,
        member_owes_cents=member_owes,
        plan_pays_cents=allowed - member_owes,
    )
    new_acc = replace(
        acc,
        deductible_met_cents=acc.deductible_met_cents + deductible_part,
        oop_met_cents=acc.oop_met_cents + member_owes,
    )
    return decision, new_acc
