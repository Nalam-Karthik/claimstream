from datetime import date

import pytest
from sqlalchemy.orm import Session

from claimstream.models import AccumulatorRow, ClaimRow
from claimstream.processor import ClaimProcessor, TransientError
from tests.helpers import make_event


def run(engine, event, processor=None):
    with Session(engine) as session, session.begin():
        return (processor or ClaimProcessor()).process(session, event)


def test_approves_and_updates_accumulator(clean_db):
    decision = run(clean_db, make_event(1))
    assert decision.status == "approved"
    with Session(clean_db) as s:
        acc = s.get(AccumulatorRow, ("M000001", 2026))
        assert acc.oop_met_cents == decision.member_owes_cents


def test_redelivery_returns_stored_decision_and_changes_nothing(clean_db):
    event = make_event(1)
    first = run(clean_db, event)
    second = run(clean_db, event)
    assert second == first
    with Session(clean_db) as s:
        assert s.query(ClaimRow).count() == 1
        assert s.get(AccumulatorRow, ("M000001", 2026)).oop_met_cents == first.member_owes_cents


def test_same_service_under_new_claim_number_is_denied_as_duplicate(clean_db):
    run(clean_db, make_event(1, service_date=date(2026, 2, 2)))
    dup = run(clean_db, make_event(2, service_date=date(2026, 2, 2)))
    assert (dup.status, dup.reason) == ("denied", "duplicate")


def test_unknown_member_is_denied(clean_db):
    decision = run(clean_db, make_event(1, member="NOPE"))
    assert (decision.status, decision.reason) == ("denied", "unknown_member")


def test_lapsed_coverage_is_denied(clean_db):
    decision = run(clean_db, make_event(1, member="M000007"))  # seed: ...7 lapsed end of 2025
    assert decision.reason == "not_eligible"


def test_transient_failure_raises_and_writes_nothing(clean_db):
    with pytest.raises(TransientError):
        run(clean_db, make_event(1), ClaimProcessor(eligibility_failure_rate=1.0))
    with Session(clean_db) as s:
        assert s.query(ClaimRow).count() == 0
