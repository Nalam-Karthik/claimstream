"""Every migration must apply, roll back and re-apply cleanly, and the models must match them."""

from alembic import command
from alembic.script import ScriptDirectory
from sqlalchemy import create_engine, inspect

from tests.conftest import TEST_URL, alembic_config, recreate_database

URL = TEST_URL.replace("claimstream_test", "claimstream_migrations")


def test_upgrade_downgrade_upgrade_roundtrip():
    recreate_database("claimstream_migrations")
    cfg = alembic_config(URL)
    command.upgrade(cfg, "head")
    command.downgrade(cfg, "base")
    engine = create_engine(URL)
    assert set(inspect(engine).get_table_names()) == {"alembic_version"}
    command.upgrade(cfg, "head")
    assert {"claims", "dead_letters", "accumulators"} <= set(inspect(engine).get_table_names())
    indexes = {ix["name"] for ix in inspect(engine).get_indexes("claims")}
    assert "ix_claims_service_fingerprint" in indexes
    engine.dispose()


def test_models_match_migrations():
    # Raises if autogenerate would emit any operation, i.e. someone changed a model without a migration.
    command.check(alembic_config(URL))


def test_history_is_linear():
    script = ScriptDirectory.from_config(alembic_config(URL))
    assert len(script.get_heads()) == 1
