"""`pulse integration` builds in its target and drops it afterwards, so it starts only on a
target it creates itself or one that PULSE_INTEGRATION_CONFIRM names."""

import duckdb
import pytest

from pulse.integration import Integration


@pytest.fixture
def warehouse(tmp_path, monkeypatch):
    monkeypatch.delenv("PULSE_INTEGRATION_CONFIRM", raising=False)
    # Past the guard the run would take minutes; reaching it is what the tests check
    monkeypatch.setattr("pulse.bench.Bench.prepare", lambda self: (_ for _ in ()).throw(Started()))
    path = tmp_path / "warehouse.duckdb"
    duckdb.connect(str(path)).close()
    return path


class Started(Exception):
    pass


def test_an_existing_duckdb_file_is_not_overwritten_or_deleted(warehouse):
    with pytest.raises(RuntimeError, match=f"PULSE_INTEGRATION_CONFIRM={warehouse} "):
        Integration(f"duckdb:{warehouse}").run()
    assert warehouse.exists()


def test_a_confirmed_or_a_new_duckdb_file_is_accepted(warehouse, monkeypatch):
    with pytest.raises(Started):
        Integration(f"duckdb:{warehouse.with_name('new.duckdb')}").run()
    with pytest.raises(Started):
        Integration("duckdb").run()
    monkeypatch.setenv("PULSE_INTEGRATION_CONFIRM", str(warehouse))
    with pytest.raises(Started):
        Integration(f"duckdb:{warehouse}").run()


def test_snowflake_is_refused_unless_its_database_is_named(monkeypatch):
    monkeypatch.setenv("SNOWFLAKE_DATABASE", "BRAND_PULSE_DEV")
    monkeypatch.setenv("PULSE_INTEGRATION_CONFIRM", "BRAND_PULSE")
    with pytest.raises(RuntimeError, match="snowflake 'BRAND_PULSE_DEV'"):
        Integration("snowflake").run()
