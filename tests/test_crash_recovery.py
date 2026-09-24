"""Kill a real worker process at each fault point, restart, and check every claim was applied
exactly once and every decision still reached the output topic."""

import os
import subprocess
import sys

import pytest

from tests.helpers import Running, make_event, publish, scalar, wait_for
from tests.test_worker import adjudicator, decided_ids


@pytest.mark.parametrize("crash_at", ["after_db_commit", "after_produce"])
def test_worker_killed_mid_batch_recovers_without_double_applying(topics, clean_db, crash_at):
    settings = topics
    group = f"crash-{crash_at}"
    env = {
        **os.environ,
        "PYTHONPATH": ".",
        "CLAIMSTREAM_CRASH_AT": crash_at,
        "CLAIMSTREAM_BATCH_MAX_MESSAGES": "10",
        "CLAIMSTREAM_CONSUMER_GROUP": group,
        "CLAIMSTREAM_TOPIC_PREFIX": settings.topic_prefix,
    }
    events = [make_event(1000 + n, member=f"M{n % 15:06d}") for n in range(40)]
    publish(settings, events)

    proc = subprocess.run(
        [sys.executable, "-m", "claimstream.worker", "submitted"], env=env, timeout=60, capture_output=True
    )
    assert proc.returncode == 137, proc.stderr.decode()[-2000:]
    committed_before_crash = scalar(clean_db, "select count(*) from claims")
    assert committed_before_crash > 0  # the dead worker's DB transaction did commit

    recovered = adjudicator(settings.model_copy(update={"consumer_group": group}), clean_db)
    with Running(recovered):
        # Waits out the dead member's session timeout (10 s in docker-compose) before it gets partitions.
        wait_for(lambda: scalar(clean_db, "select count(*) from claims") == 40, timeout=60)

    assert scalar(clean_db, "select sum(oop_met_cents) from accumulators") == scalar(
        clean_db, "select sum(member_owes_cents) from claims"
    )
    want = {str(e.claim_id) for e in events}
    assert want <= decided_ids(settings, want, f"reader-{crash_at}")
