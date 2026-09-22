"""Consumer workers: the adjudication stages and the DLQ sink.

One batch goes through these steps, in this order:

  1. consume up to N messages
  2. ONE Postgres transaction for the batch, with a SAVEPOINT per message, so a failing message
     rolls back alone and the rest of the batch still commits
  3. produce the results (decisions / retries / dead letters) and flush until the brokers ack
  4. commit the Kafka offsets

A crash anywhere before step 4 means the batch is redelivered. Messages whose claim row was
committed are recognised by primary key and their stored decision is re-emitted, so the
database effect happens exactly once and the output topic gets it at least once (keyed by claim
id, so downstream readers can de-duplicate).

Usage: python -m claimstream.worker submitted|retry-0|retry-1|dlq
"""

import argparse
import logging
import os
import signal
import time
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from confluent_kafka import Consumer, KafkaError, KafkaException, Message, Producer
from prometheus_client import start_http_server
from pydantic import ValidationError
from sqlalchemy import create_engine
from sqlalchemy.engine import Engine
from sqlalchemy.orm import Session

from claimstream import metrics
from claimstream.events import ClaimSubmitted
from claimstream.kafka import consumer_config, ensure_topics, producer_config
from claimstream.models import DeadLetterRow
from claimstream.processor import BatchCache, ClaimProcessor, TransientError
from claimstream.settings import Settings, get_settings

log = logging.getLogger("claimstream.worker")

H_ATTEMPT = "x-attempt"
H_ERROR = "x-error"
H_ORIGIN = "x-origin"  # topic/partition/offset where the message was first consumed


def crash_point(settings: Settings, name: str) -> None:
    """Fault injection: die like a SIGKILL would, with no cleanup and no offset commit."""
    if settings.crash_at == name:
        log.warning("crash injected at %s", name)
        os._exit(137)


def header(msg: Message, name: str) -> str | None:
    for key, value in msg.headers() or []:
        if key == name and value is not None:
            return value.decode()
    return None


@dataclass(frozen=True)
class Outgoing:
    topic: str
    key: bytes | None
    value: bytes
    headers: dict[str, bytes]


@dataclass(frozen=True)
class Stage:
    """Where an adjudicator reads from, how long it holds messages, and where failures go."""

    name: str
    source: str
    delay_s: int
    on_transient: str  # next retry tier, or the DLQ after the last one

    @classmethod
    def build(cls, settings: Settings, name: str) -> "Stage":
        tiers = len(settings.retry_delays_s)
        if name == "submitted":
            nxt = settings.retry_topic(0) if tiers else settings.dlq_topic
            return cls(name, settings.submitted_topic, 0, nxt)
        tier = int(name.removeprefix("retry-"))
        nxt = settings.retry_topic(tier + 1) if tier + 1 < tiers else settings.dlq_topic
        return cls(name, settings.retry_topic(tier), settings.retry_delays_s[tier], nxt)


class BatchWorker:
    """consume -> handle(batch, session) -> produce -> commit offsets."""

    def __init__(self, settings: Settings, engine: Engine, source: str, group: str):
        self.settings = settings
        self.engine = engine
        self.source = source
        self.consumer = Consumer(consumer_config(settings, group))
        self.producer = Producer(producer_config(settings, **{"linger.ms": 2}))
        self._running = True
        self._delivery_errors: list[KafkaError] = []

    def stop(self, *_: Any) -> None:
        self._running = False

    def handle(self, session: Session, batch: list[Message]) -> list[Outgoing]:
        raise NotImplementedError

    def before_batch(self, batch: list[Message]) -> None:
        """Hook for stages that must hold messages back (retry delays)."""

    def run(self, max_idle_polls: int | None = None) -> None:
        self.consumer.subscribe([self.source])
        idle = 0
        try:
            while self._running:
                batch = self.consumer.consume(self.settings.batch_max_messages, self.settings.batch_timeout_s)
                batch = [m for m in batch if not self._is_ignorable(m)]
                if not batch:
                    idle += 1
                    if max_idle_polls is not None and idle >= max_idle_polls:
                        return
                    continue
                idle = 0
                self.process_batch(batch)
        finally:
            self.consumer.close()
            self.producer.flush(10)

    def process_batch(self, batch: list[Message]) -> None:
        started = time.perf_counter()
        self.before_batch(batch)
        with Session(self.engine) as session, session.begin():
            outgoing = self.handle(session, batch)
        crash_point(self.settings, "after_db_commit")

        self._delivery_errors.clear()
        for out in outgoing:
            self._produce(out)
        remaining = self.producer.flush(30)
        if remaining or self._delivery_errors:
            # Never commit offsets for output we can't prove was written; the batch will be
            # redelivered and the stored decisions re-emitted.
            raise KafkaException(f"{remaining} undelivered, errors={self._delivery_errors[:3]}")
        crash_point(self.settings, "after_produce")

        self.consumer.commit(asynchronous=False)
        metrics.batch_size.observe(len(batch))
        metrics.batch_seconds.labels(self.source).observe(time.perf_counter() - started)

    def _produce(self, out: Outgoing) -> None:
        def on_delivery(err: KafkaError | None, _msg: Message) -> None:
            if err is not None:
                self._delivery_errors.append(err)

        while True:
            try:
                self.producer.produce(
                    out.topic, out.value, out.key, headers=out.headers, on_delivery=on_delivery
                )
                return
            except BufferError:
                self.producer.poll(0.05)

    @staticmethod
    def _is_ignorable(msg: Message) -> bool:
        err = msg.error()
        if err is None:
            return False
        if err.code() == KafkaError._PARTITION_EOF:
            return True
        raise KafkaException(err)


class AdjudicationWorker(BatchWorker):
    def __init__(self, settings: Settings, engine: Engine, stage: Stage, processor: ClaimProcessor):
        group = (
            settings.consumer_group
            if stage.name == "submitted"
            else f"{settings.consumer_group}-{stage.name}"
        )
        super().__init__(settings, engine, stage.source, group)
        self.stage = stage
        self.processor = processor

    def before_batch(self, batch: list[Message]) -> None:
        if not self.stage.delay_s:
            return
        # Retry topics are written in time order, so holding the batch until its newest message is
        # due keeps every message at least delay_s behind its failure without busy-polling.
        newest_ms = max(m.timestamp()[1] for m in batch)
        wait = newest_ms / 1000 + self.stage.delay_s - time.time()
        if wait > 0:
            time.sleep(wait)

    def handle(self, session: Session, batch: list[Message]) -> list[Outgoing]:
        outgoing: list[Outgoing] = []
        parsed: list[tuple[Message, ClaimSubmitted]] = []
        for msg in batch:
            try:
                parsed.append((msg, ClaimSubmitted.model_validate_json(msg.value())))
            except ValidationError as exc:
                # A malformed message will never succeed: straight to the DLQ, no retries.
                attempt = int(header(msg, H_ATTEMPT) or 0)
                outgoing.append(self._failure(msg, self.settings.dlq_topic, f"invalid: {exc}", attempt))
                metrics.claims_processed.labels(self.stage.name, "invalid").inc()

        cache = BatchCache.load(session, [event for _, event in parsed])
        for msg, event in parsed:
            attempt = int(header(msg, H_ATTEMPT) or 0)
            try:
                with session.begin_nested():
                    decision = self.processor.process(session, event, attempt, cache)
            except TransientError as exc:
                outgoing.append(self._failure(msg, self.stage.on_transient, str(exc), attempt + 1))
                metrics.claims_processed.labels(self.stage.name, "retry").inc()
                continue
            outgoing.append(
                Outgoing(
                    self.settings.adjudicated_topic,
                    str(decision.claim_id).encode(),
                    decision.model_dump_json().encode(),
                    {},
                )
            )
            metrics.claims_processed.labels(self.stage.name, decision.status).inc()
            metrics.end_to_end_seconds.observe((datetime.now(UTC) - event.submitted_at).total_seconds())
        return outgoing

    def _failure(self, msg: Message, topic: str, error: str, attempt: int) -> Outgoing:
        origin = header(msg, H_ORIGIN) or f"{msg.topic()}/{msg.partition()}/{msg.offset()}"
        return Outgoing(
            topic,
            msg.key(),
            msg.value(),
            {H_ATTEMPT: str(attempt).encode(), H_ERROR: error[:500].encode(), H_ORIGIN: origin.encode()},
        )


class DeadLetterWorker(BatchWorker):
    """Persists the DLQ into Postgres so an operator can inspect and replay it over the API."""

    def __init__(self, settings: Settings, engine: Engine):
        super().__init__(settings, engine, settings.dlq_topic, f"{settings.consumer_group}-dlq")

    def handle(self, session: Session, batch: list[Message]) -> list[Outgoing]:
        for msg in batch:
            topic, partition, offset = (header(msg, H_ORIGIN) or f"{msg.topic()}/0/0").rsplit("/", 2)
            session.add(
                DeadLetterRow(
                    source_topic=topic,
                    source_partition=int(partition),
                    source_offset=int(offset),
                    key=msg.key(),
                    payload=msg.value(),
                    error=header(msg, H_ERROR) or "unknown",
                    attempts=int(header(msg, H_ATTEMPT) or 0),
                )
            )
            metrics.claims_processed.labels("dlq", "stored").inc()
        return []


def build_worker(settings: Settings, name: str) -> BatchWorker:
    engine = create_engine(settings.database_url, pool_size=2)
    if name == "dlq":
        return DeadLetterWorker(settings, engine)
    processor = ClaimProcessor(settings.eligibility_failure_rate)
    return AdjudicationWorker(settings, engine, Stage.build(settings, name), processor)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("stage", help="submitted | retry-<n> | dlq")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")

    settings = get_settings()
    ensure_topics(settings)
    if settings.metrics_port:
        start_http_server(settings.metrics_port)
    worker = build_worker(settings, args.stage)
    signal.signal(signal.SIGTERM, worker.stop)
    signal.signal(signal.SIGINT, worker.stop)
    log.info("worker %s consuming %s", args.stage, worker.source)
    worker.run()


if __name__ == "__main__":
    main()
