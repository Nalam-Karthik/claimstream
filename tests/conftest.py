"""Tests run against the docker compose Kafka cluster and Postgres (make up).

Each session gets its own database (claimstream_test, migrated with Alembic) and its own topic
prefix, so test runs never see each other's messages or the dev stack's data.
"""

import os
import uuid

TOPIC_PREFIX = f"test-{uuid.uuid4().hex[:8]}"
ADMIN_URL = "postgresql+psycopg://claimstream:claimstream@localhost:5547/claimstream"
TEST_URL = ADMIN_URL.rsplit("/", 1)[0] + "/claimstream_test"
os.environ["CLAIMSTREAM_DATABASE_URL"] = TEST_URL
os.environ["CLAIMSTREAM_TOPIC_PREFIX"] = TOPIC_PREFIX
os.environ["CLAIMSTREAM_RETRY_DELAYS_S"] = "[1,2]"
os.environ["CLAIMSTREAM_SUBMITTED_PARTITIONS"] = "3"

import pytest  # noqa: E402
from alembic import command  # noqa: E402
from alembic.config import Config  # noqa: E402
from confluent_kafka.admin import AdminClient  # noqa: E402
from sqlalchemy import create_engine, text  # noqa: E402
from sqlalchemy.orm import Session  # noqa: E402

from claimstream.kafka import ensure_topics  # noqa: E402
from claimstream.settings import Settings, get_settings  # noqa: E402
from scripts.seed import seed  # noqa: E402


def recreate_database(name: str) -> None:
    admin = create_engine(ADMIN_URL, isolation_level="AUTOCOMMIT")
    with admin.connect() as conn:
        conn.execute(text(f"DROP DATABASE IF EXISTS {name} WITH (FORCE)"))
        conn.execute(text(f"CREATE DATABASE {name}"))
    admin.dispose()


def alembic_config(url: str) -> Config:
    cfg = Config("alembic.ini")
    cfg.set_main_option("sqlalchemy.url", url)
    return cfg


@pytest.fixture(scope="session")
def settings() -> Settings:
    get_settings.cache_clear()
    return get_settings()


@pytest.fixture(scope="session")
def engine(settings: Settings):
    recreate_database("claimstream_test")
    command.upgrade(alembic_config(settings.database_url), "head")
    eng = create_engine(settings.database_url)
    with Session(eng) as session, session.begin():
        seed(session, members=200)
    yield eng
    eng.dispose()


@pytest.fixture
def topics(settings: Settings, request) -> Settings:
    """Fresh topics per test, so no test ever consumes another test's messages."""
    isolated = settings.model_copy(update={"topic_prefix": f"{TOPIC_PREFIX}-{uuid.uuid4().hex[:6]}"})
    ensure_topics(isolated)
    return isolated


@pytest.fixture(scope="session", autouse=True)
def _delete_test_topics(settings: Settings):
    yield
    admin = AdminClient({"bootstrap.servers": settings.kafka_bootstrap})
    names = [t for t in admin.list_topics(timeout=10).topics if t.startswith(TOPIC_PREFIX)]
    if names:
        for future in admin.delete_topics(names).values():
            future.result()


@pytest.fixture
def clean_db(engine):
    with engine.begin() as conn:
        conn.execute(text("TRUNCATE claims, accumulators, dead_letters"))
    return engine
