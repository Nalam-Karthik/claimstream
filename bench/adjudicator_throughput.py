"""How much does batching the DB transaction buy the adjudicator? And do more instances help?

For each configuration: fresh topics, N claim events preloaded, then real worker processes drain
them into Postgres; throughput = N / time until the last claim row is committed.
Writes bench/results/adjudicator.md (picked up by bench/report.py).

  .venv/bin/python bench/adjudicator_throughput.py [--events 20000]
"""

import argparse
import os
import subprocess
import sys
import time
import uuid
from pathlib import Path

from sqlalchemy import create_engine, text

from claimstream.kafka import ensure_topics
from claimstream.settings import get_settings
from tests.helpers import make_event, publish

CONFIGS = [  # (batch_max_messages, worker processes)
    (1, 1),
    (10, 1),
    (100, 1),
    (500, 1),
    (500, 3),
    (500, 6),
]
OUT = Path(__file__).parent / "results" / "adjudicator.md"


def run(batch: int, workers: int, events: int) -> float:
    base = get_settings()
    settings = base.model_copy(update={"topic_prefix": f"bench-adj-{uuid.uuid4().hex[:6]}"})
    ensure_topics(settings)
    engine = create_engine(settings.database_url)
    with engine.begin() as conn:
        conn.execute(text("TRUNCATE claims, accumulators"))
    publish(settings, [make_event(n, member=f"M{n % 10_000:06d}", provider="BENCH") for n in range(events)])

    env = {
        **os.environ,
        "PYTHONPATH": ".",
        "CLAIMSTREAM_TOPIC_PREFIX": settings.topic_prefix,
        "CLAIMSTREAM_BATCH_MAX_MESSAGES": str(batch),
        "CLAIMSTREAM_CONSUMER_GROUP": f"bench-{batch}-{workers}-{uuid.uuid4().hex[:4]}",
    }
    started = time.perf_counter()
    procs = [
        subprocess.Popen(
            [sys.executable, "-m", "claimstream.worker", "submitted"],
            env=env,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        for _ in range(workers)
    ]
    try:
        while True:
            with engine.connect() as conn:
                done = conn.execute(text("select count(*) from claims")).scalar()
            if done >= events:
                break
            time.sleep(0.05)
        elapsed = time.perf_counter() - started
    finally:
        for p in procs:
            p.terminate()
        for p in procs:
            p.wait(15)
    engine.dispose()
    return events / elapsed


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--events", type=int, default=20_000)
    args = parser.parse_args()
    rows = []
    for batch, workers in CONFIGS:
        rate = run(batch, workers, args.events)
        print(f"batch={batch:<4} workers={workers}  {rate:,.0f} claims/s")
        rows.append(f"| {batch} | {workers} | {rate:,.0f} |")
    OUT.parent.mkdir(exist_ok=True)
    OUT.write_text(
        f"{args.events:,} claims per run; each claim is a full adjudication (member + plan lookup, "
        "duplicate check, locked accumulator update, insert) in Postgres. Time includes process "
        "start and the consumer group join, so small runs understate the steady-state rate.\n\n"
        "| batch_max_messages | worker processes | claims/s |\n|---:|---:|---:|\n" + "\n".join(rows)
    )


if __name__ == "__main__":
    main()
