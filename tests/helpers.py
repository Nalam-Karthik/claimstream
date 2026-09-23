import threading
import time
from collections.abc import Callable
from datetime import UTC, date, datetime

from confluent_kafka import Producer
from sqlalchemy import text

from claimstream.events import ClaimIn, ClaimSubmitted
from claimstream.kafka import producer_config
from claimstream.settings import Settings
from claimstream.worker import BatchWorker


def make_event(
    n: int, member: str = "M000001", code: str = "99213", billed: int = 150_00, **kw
) -> ClaimSubmitted:
    body = ClaimIn(
        member_id=member,
        provider_id=kw.pop("provider", "P1"),
        external_claim_id=f"E{n}",
        procedure_code=code,
        billed_cents=billed,
        service_date=kw.pop("service_date", date(2026, 1, 1 + n % 28)),
        **kw,
    )
    return ClaimSubmitted.from_request(body)


def publish(
    settings: Settings, events: list[ClaimSubmitted], topic: str | None = None, raw: list[bytes] = ()
) -> None:
    producer = Producer(producer_config(settings))
    for event in events:
        producer.produce(
            topic or settings.submitted_topic, event.model_dump_json().encode(), event.member_id.encode()
        )
    for value in raw:
        producer.produce(topic or settings.submitted_topic, value, b"bad")
    assert producer.flush(15) == 0


def wait_for(predicate: Callable[[], bool], timeout: float = 30.0, interval: float = 0.2) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(interval)
    raise AssertionError("condition not met before timeout")


class Running:
    """Run a worker on a thread for the duration of a with-block."""

    def __init__(self, worker: BatchWorker):
        self.worker = worker
        self.error: BaseException | None = None
        self.thread = threading.Thread(target=self._run, daemon=True)

    def _run(self) -> None:
        try:
            self.worker.run()
        except BaseException as exc:  # surfaced in __exit__
            self.error = exc

    def __enter__(self) -> BatchWorker:
        self.thread.start()
        return self.worker

    def __exit__(self, *exc) -> None:
        self.worker.stop()
        self.thread.join(15)
        if self.error and not exc[0]:
            raise self.error


def scalar(engine, sql: str, **params):
    with engine.connect() as conn:
        return conn.execute(text(sql), params).scalar()


def now() -> datetime:
    return datetime.now(UTC)
