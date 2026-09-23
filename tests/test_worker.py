"""Integration: real Kafka cluster, real consumer groups, real Postgres."""

import json

from confluent_kafka import Consumer

from claimstream.kafka import consumer_config
from claimstream.processor import ClaimProcessor
from claimstream.worker import AdjudicationWorker, DeadLetterWorker, Stage
from tests.helpers import Running, make_event, publish, scalar, wait_for


def adjudicator(settings, engine, stage="submitted", failure_rate=0.0):
    return AdjudicationWorker(settings, engine, Stage.build(settings, stage), ClaimProcessor(failure_rate))


def decided_ids(settings, want: set[str], group: str) -> set[str]:
    """Read the decisions topic until every id in `want` has appeared; return all ids seen."""
    consumer = Consumer(consumer_config(settings, group))
    consumer.subscribe([settings.adjudicated_topic])
    seen: set[str] = set()

    def poll() -> bool:
        seen.update(json.loads(m.value())["claim_id"] for m in consumer.consume(200, 0.5) if not m.error())
        return want <= seen

    try:
        wait_for(poll)
    finally:
        consumer.close()
    return seen


def test_stage_routing(settings):
    assert Stage.build(settings, "submitted").on_transient == settings.retry_topic(0)
    assert Stage.build(settings, "retry-0").on_transient == settings.retry_topic(1)
    assert Stage.build(settings, "retry-1").on_transient == settings.dlq_topic
    assert Stage.build(settings, "retry-1").delay_s == settings.retry_delays_s[1]


def test_claims_flow_to_postgres_and_decisions_topic(topics, clean_db):
    settings = topics
    events = [make_event(n, member=f"M{n % 20:06d}") for n in range(60)]
    publish(settings, events)
    with Running(adjudicator(settings, clean_db)):
        wait_for(lambda: scalar(clean_db, "select count(*) from claims") == 60)

    want = {str(e.claim_id) for e in events}
    assert want <= decided_ids(settings, want, "reader-flow")
    # Accumulators equal the sum of what members were charged: each claim applied exactly once.
    assert scalar(clean_db, "select sum(oop_met_cents) from accumulators") == scalar(
        clean_db, "select sum(member_owes_cents) from claims"
    )


def test_duplicate_messages_apply_once(topics, clean_db):
    settings = topics
    event = make_event(1)
    publish(settings, [event, event, event])
    with Running(adjudicator(settings, clean_db)):
        wait_for(lambda: scalar(clean_db, "select count(*) from claims") == 1)
    owes = scalar(clean_db, "select member_owes_cents from claims")
    assert scalar(clean_db, "select oop_met_cents from accumulators") == owes


def test_transient_failure_is_retried_on_the_next_tier(topics, clean_db):
    settings = topics
    event = make_event(5, member="M000002")
    publish(settings, [event])
    with (
        Running(adjudicator(settings, clean_db, failure_rate=1.0)),
        Running(adjudicator(settings, clean_db, "retry-0")),
    ):
        wait_for(lambda: scalar(clean_db, "select count(*) from claims") == 1)
    assert scalar(clean_db, "select attempt from claims") == 1


def test_exhausted_and_invalid_messages_end_in_the_dlq(topics, clean_db):
    settings = topics
    publish(settings, [make_event(9, member="M000003")])
    publish(settings, [], raw=[b'{"not": "a claim"}'])
    workers = [
        adjudicator(settings, clean_db, "submitted", 1.0),
        adjudicator(settings, clean_db, "retry-0", 1.0),
        adjudicator(settings, clean_db, "retry-1", 1.0),
        DeadLetterWorker(settings, clean_db),
    ]
    with Running(workers[0]), Running(workers[1]), Running(workers[2]), Running(workers[3]):
        wait_for(lambda: scalar(clean_db, "select count(*) from dead_letters") == 2, timeout=45)
    assert scalar(clean_db, "select count(*) from claims") == 0
    assert scalar(clean_db, "select max(attempts) from dead_letters") == 3
    assert scalar(clean_db, "select count(*) from dead_letters where error like 'invalid%'") == 1
    assert (
        scalar(clean_db, "select source_topic from dead_letters where attempts = 3")
        == settings.submitted_topic
    )
