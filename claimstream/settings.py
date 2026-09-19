from functools import lru_cache

from pydantic import field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="CLAIMSTREAM_", env_file=".env", extra="ignore")

    # psycopg (sync) URL; the API derives its asyncpg URL from it.
    database_url: str = "postgresql+psycopg://claimstream:claimstream@localhost:5547/claimstream"
    kafka_bootstrap: str = "localhost:29091,localhost:29092,localhost:29093"

    # Topic layout. Keying claims.submitted by member_id keeps one member's claims in order on one
    # partition, so a member's deductible accumulator is only ever touched by one consumer at a time.
    topic_prefix: str = "claims"
    submitted_partitions: int = 12
    replication_factor: int = 3

    # Retry tiers: (topic suffix, delay seconds). After the last tier a message goes to the DLQ.
    retry_delays_s: tuple[int, ...] = (5, 30)

    consumer_group: str = "adjudicator"
    batch_max_messages: int = 500
    batch_timeout_s: float = 0.05

    # Fault injection for tests and the crash demo, e.g. "after_db_commit".
    crash_at: str | None = None
    # Probability that the (simulated) eligibility service times out, to exercise the retry path.
    eligibility_failure_rate: float = 0.0

    metrics_port: int = 0

    @field_validator("retry_delays_s")
    @classmethod
    def _delays_increase(cls, delays: tuple[int, ...]) -> tuple[int, ...]:
        # Topic names come from the delay, and later tiers should back off further.
        if any(b <= a for a, b in zip(delays, delays[1:], strict=False)) or any(d <= 0 for d in delays):
            raise ValueError("retry_delays_s must be positive and strictly increasing")
        return delays

    @property
    def async_database_url(self) -> str:
        return self.database_url.replace("+psycopg", "+asyncpg")

    def topic(self, name: str) -> str:
        return f"{self.topic_prefix}.{name}"

    @property
    def submitted_topic(self) -> str:
        return self.topic("submitted")

    @property
    def adjudicated_topic(self) -> str:
        return self.topic("adjudicated")

    @property
    def dlq_topic(self) -> str:
        return self.topic("dlq")

    def retry_topic(self, tier: int) -> str:
        return self.topic(f"retry.{self.retry_delays_s[tier]}s")


@lru_cache
def get_settings() -> Settings:
    return Settings()
