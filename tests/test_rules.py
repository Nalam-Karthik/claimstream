from datetime import date

import pytest

from claimstream.rules import Accumulator, ClaimLine, Member, Plan, Reason, Status, adjudicate

PLAN = Plan(
    id="SILVER",
    deductible_cents=100_00,
    coinsurance_pct=20,
    oop_max_cents=300_00,
    fee_schedule={"99213": 120_00, "70553": 1_400_00},
    prior_auth_codes=frozenset({"70553"}),
)
MEMBER = Member("M1", "SILVER", date(2025, 1, 1), None)


def claim(code="99213", billed=150_00, day=date(2026, 3, 1), auth=None) -> ClaimLine:
    return ClaimLine(code, billed, day, auth)


def test_deductible_is_paid_first_then_coinsurance():
    decision, acc = adjudicate(claim(), MEMBER, PLAN, Accumulator())
    # allowed = min(150, 120) = 120; deductible 100; coinsurance 20% of 20 = 4
    assert decision.status is Status.APPROVED
    assert (decision.allowed_cents, decision.member_owes_cents, decision.plan_pays_cents) == (
        120_00,
        104_00,
        16_00,
    )
    assert acc == Accumulator(deductible_met_cents=100_00, oop_met_cents=104_00)


def test_after_deductible_member_pays_only_coinsurance():
    decision, acc = adjudicate(claim(), MEMBER, PLAN, Accumulator(100_00, 104_00))
    assert decision.member_owes_cents == 24_00
    assert decision.plan_pays_cents == 96_00
    assert acc.deductible_met_cents == 100_00


def test_out_of_pocket_max_caps_member_share():
    decision, acc = adjudicate(claim(), MEMBER, PLAN, Accumulator(100_00, 290_00))
    assert decision.member_owes_cents == 10_00
    assert decision.plan_pays_cents == 110_00
    assert acc.oop_met_cents == PLAN.oop_max_cents


def test_once_oop_max_is_reached_plan_pays_everything():
    decision, _ = adjudicate(claim(), MEMBER, PLAN, Accumulator(100_00, 300_00))
    assert decision.member_owes_cents == 0
    assert decision.plan_pays_cents == 120_00


@pytest.mark.parametrize(
    ("member", "line", "status", "reason"),
    [
        (Member("M1", "SILVER", date(2026, 6, 1), None), claim(), Status.DENIED, Reason.NOT_ELIGIBLE),
        (
            Member("M1", "SILVER", date(2024, 1, 1), date(2025, 12, 31)),
            claim(),
            Status.DENIED,
            Reason.NOT_ELIGIBLE,
        ),
        (MEMBER, claim(code="00000"), Status.DENIED, Reason.NOT_COVERED),
        (MEMBER, claim(code="70553"), Status.PENDED, Reason.PRIOR_AUTH_REQUIRED),
    ],
)
def test_rejections_do_not_touch_accumulators(member, line, status, reason):
    start = Accumulator(10_00, 10_00)
    decision, acc = adjudicate(line, member, PLAN, start)
    assert (decision.status, decision.reason) == (status, reason)
    assert decision.plan_pays_cents == 0
    assert acc == start


def test_prior_auth_present_is_approved():
    decision, _ = adjudicate(claim(code="70553", billed=2_000_00, auth="PA-1"), MEMBER, PLAN, Accumulator())
    assert decision.status is Status.APPROVED
    assert decision.allowed_cents == 1_400_00


def test_split_always_adds_up_and_rounds_in_integers():
    acc = Accumulator()
    for billed in [1, 33, 99_99, 123_45, 150_00, 7]:
        decision, acc = adjudicate(claim(billed=billed), MEMBER, PLAN, acc)
        assert decision.member_owes_cents + decision.plan_pays_cents == decision.allowed_cents
        assert acc.oop_met_cents <= PLAN.oop_max_cents
