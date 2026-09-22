"""Seed plans and members: `python scripts/seed.py [--members 10000]`.

Members are named M000000..; members whose number ends in 7 have coverage that ended in 2025,
so a share of claims is denied for eligibility, as in real traffic.
"""

import argparse
from datetime import date

from sqlalchemy import create_engine, text
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.orm import Session

from claimstream.models import MemberRow, PlanRow
from claimstream.settings import get_settings

# Procedure code -> max allowed amount in cents (a tiny fee schedule).
FEE_SCHEDULE = {
    "99213": 12_000,  # office visit
    "99214": 18_000,
    "80053": 4_500,  # metabolic panel
    "71046": 9_000,  # chest x-ray
    "70553": 140_000,  # brain MRI
    "29881": 420_000,  # knee arthroscopy
}
PRIOR_AUTH = ["70553", "29881"]

PLANS = [
    PlanRow(
        id="BRONZE",
        deductible_cents=500_000,
        coinsurance_pct=40,
        oop_max_cents=900_000,
        fee_schedule=FEE_SCHEDULE,
        prior_auth_codes=PRIOR_AUTH,
    ),
    PlanRow(
        id="SILVER",
        deductible_cents=250_000,
        coinsurance_pct=30,
        oop_max_cents=700_000,
        fee_schedule=FEE_SCHEDULE,
        prior_auth_codes=PRIOR_AUTH,
    ),
    PlanRow(
        id="GOLD",
        deductible_cents=100_000,
        coinsurance_pct=20,
        oop_max_cents=400_000,
        fee_schedule=FEE_SCHEDULE,
        prior_auth_codes=PRIOR_AUTH,
    ),
]


def member_id(n: int) -> str:
    return f"M{n:06d}"


def seed(session: Session, members: int) -> None:
    for plan in PLANS:
        session.merge(plan)
    session.flush()
    rows = [
        {
            "id": member_id(n),
            "plan_id": PLANS[n % len(PLANS)].id,
            "coverage_start": date(2024, 1, 1),
            "coverage_end": date(2025, 12, 31) if n % 10 == 7 else None,
        }
        for n in range(members)
    ]
    for start in range(0, len(rows), 5000):
        session.execute(insert(MemberRow).values(rows[start : start + 5000]).on_conflict_do_nothing())


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--members", type=int, default=10_000)
    parser.add_argument("--reset", action="store_true", help="delete claims, accumulators, dead letters")
    args = parser.parse_args()
    engine = create_engine(get_settings().database_url)
    with Session(engine) as session, session.begin():
        if args.reset:
            session.execute(text("TRUNCATE claims, accumulators, dead_letters"))
        seed(session, args.members)
    print(f"seeded {len(PLANS)} plans, {args.members} members")


if __name__ == "__main__":
    main()
