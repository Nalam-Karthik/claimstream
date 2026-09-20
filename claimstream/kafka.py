"""Kafka client configuration, topic setup and an asyncio bridge for the librdkafka producer."""

import asyncio
import logging
import threading
from typing import Any

from confluent_kafka import KafkaException, Producer
from confluent_kafka.admin import AdminClient, NewTopic

from claimstream.settings import Settings

log = logging.getLogger(__name__)


def producer_config(settings: Settings, **overrides: Any) -> dict[str, Any]:
    return {
        "bootstrap.servers": settings.kafka_bootstrap,
        # Idempotence gives each producer a PID and per-partition sequence numbers, so a retried
        # send after a lost ack is de-duplicated by the broker instead of written twice. It also
        # forces acks=all: a write is only acknowledged once every in-sync replica has it.
        "enable.idempotence": True,
        "acks": "all",
        "linger.ms": 5,
        "compression.type": "lz4",
        "delivery.timeout.ms": 30_000,
        # Failover tuning. When a broker dies without closing its sockets (power loss, a killed
        # container), in-flight requests to it otherwise wait out the 30 s default request
        # timeout. Failing them after 3 s lets librdkafka refresh metadata, find the new
        # partition leader and resend; idempotence keeps the resend from duplicating.
        "request.timeout.ms": 3_000,
        "socket.connection.setup.timeout.ms": 3_000,
        "topic.metadata.refresh.interval.ms": 10_000,
        **overrides,
    }


def consumer_config(settings: Settings, group: str, **overrides: Any) -> dict[str, Any]:
    return {
        "bootstrap.servers": settings.kafka_bootstrap,
        "group.id": group,
        # KIP-848 rebalance protocol (default on Kafka 4.0 brokers): the broker computes
        # assignments incrementally, so adding a consumer doesn't stop the whole group.
        "group.protocol": "consumer",
        "enable.auto.commit": False,  # offsets are committed only after the DB transaction
        "auto.offset.reset": "earliest",
        "isolation.level": "read_committed",
        **overrides,
    }


def topic_specs(settings: Settings) -> list[NewTopic]:
    rf = settings.replication_factor
    durable = {"min.insync.replicas": str(min(2, rf))}
    specs = [
        NewTopic(settings.submitted_topic, settings.submitted_partitions, rf, config=durable),
        NewTopic(settings.adjudicated_topic, settings.submitted_partitions, rf, config=durable),
        NewTopic(settings.dlq_topic, 3, rf, config={**durable, "retention.ms": str(30 * 86_400_000)}),
    ]
    specs += [
        NewTopic(settings.retry_topic(tier), 3, rf, config=durable)
        for tier in range(len(settings.retry_delays_s))
    ]
    return specs


def ensure_topics(settings: Settings) -> None:
    admin = AdminClient({"bootstrap.servers": settings.kafka_bootstrap})
    existing = set(admin.list_topics(timeout=10).topics)
    missing = [spec for spec in topic_specs(settings) if spec.topic not in existing]
    if not missing:
        return
    for topic, future in admin.create_topics(missing).items():
        try:
            future.result()
            log.info("created topic %s", topic)
        except KafkaException as exc:
            if "TOPIC_ALREADY_EXISTS" not in str(exc):
                raise


class AsyncProducer:
    """Awaitable sends on top of confluent_kafka.Producer.

    librdkafka batches and sends on its own threads; delivery reports arrive when someone calls
    poll(). A daemon thread polls continuously and resolves one asyncio future per message, so a
    request handler can `await send(...)` and only answer once the brokers have acked the write.
    (confluent_kafka.aio.AIOProducer adds a second, app-side buffer with a 1 s default flush timer,
    which would put up to a second of latency on every request at low traffic.)
    """

    def __init__(self, config: dict[str, Any]):
        self._producer = Producer(config)
        self._closed = threading.Event()
        self._poller = threading.Thread(target=self._poll_loop, name="kafka-poll", daemon=True)
        self._poller.start()

    def _poll_loop(self) -> None:
        while not self._closed.is_set():
            self._producer.poll(0.1)

    async def send(
        self, topic: str, value: bytes, key: bytes | None = None, headers: dict[str, bytes] | None = None
    ) -> Any:
        loop = asyncio.get_running_loop()
        future: asyncio.Future[Any] = loop.create_future()

        def on_delivery(err: Any, msg: Any) -> None:
            if err is not None:
                loop.call_soon_threadsafe(_set_exception, future, KafkaException(err))
            else:
                loop.call_soon_threadsafe(_set_result, future, msg)

        while True:
            try:
                self._producer.produce(topic, value, key, headers=headers, on_delivery=on_delivery)
                break
            except BufferError:  # local queue full: back off and let the poller drain it
                await asyncio.sleep(0.01)
        return await future

    def close(self, timeout: float = 10.0) -> None:
        self._producer.flush(timeout)
        self._closed.set()
        self._poller.join(timeout=1)


def _set_result(future: asyncio.Future[Any], value: Any) -> None:
    if not future.done():
        future.set_result(value)


def _set_exception(future: asyncio.Future[Any], exc: BaseException) -> None:
    if not future.done():
        future.set_exception(exc)
