import re
from datetime import date

import pyarrow as pa
import pytest

from pulse import bench
from pulse.bench import Bench, Phase, Prices, run_bench, to_markdown
from pulse.warehouses import QueryStats, SnowflakeSession, open_session


@pytest.mark.parametrize("warehouse", ["bigquery:proj", "snowflake"])
def test_cloud_benchmarks_need_explicit_opt_in(tmp_path, warehouse):
    with pytest.raises(SystemExit, match="billable: pass --allow-cloud"):
        run_bench(warehouse, 3, 10, date(2026, 11, 30), 1, tmp_path, False, Prices())
    assert not list(tmp_path.iterdir())


def test_unreported_metrics_render_as_not_available():
    phase = Phase("query:x", wall_seconds=[0.5, 0.25, 0.75])
    summary = phase.summary()
    assert summary["median_seconds"] == 0.5 and summary["first_seconds"] == 0.5
    result = {
        "warehouse": "duckdb",
        "dataset": {"brands": 3, "days": 10, "rows_in_lake": 33},
        "repeats": 3,
        "measured_at": "2026-12-14T00:00:00+00:00",
        "environment": {"platform": "test", "cpu_count": 1, "git_sha": "abc"},
        "phases": [summary],
    }
    assert "| query:x | 0.500 | 0.500 | 0.250 | 0.750 | n/a | n/a | n/a |" in to_markdown(result)


def test_unknown_warehouse_spec_is_rejected():
    with pytest.raises(ValueError, match="unknown warehouse"):
        open_session("postgres:db")


@pytest.mark.parametrize(
    ("warehouse", "confirmed"),
    [("snowflake", None), ("snowflake", "OTHER_DB"), ("bigquery:proj", None)],
)
def test_a_cloud_target_must_be_named_before_it_is_overwritten(
    tmp_path, monkeypatch, warehouse, confirmed
):
    monkeypatch.delenv("SNOWFLAKE_DATABASE", raising=False)  # the default is the real database
    monkeypatch.setenv("PULSE_LAKE_URI", "gs://bucket")
    monkeypatch.setattr(Bench, "run", lambda self: pytest.fail("the benchmark started"))
    if confirmed:
        monkeypatch.setenv("PULSE_INTEGRATION_CONFIRM", confirmed)
    else:
        monkeypatch.delenv("PULSE_INTEGRATION_CONFIRM", raising=False)
    with pytest.raises(RuntimeError, match="PULSE_INTEGRATION_CONFIRM=(BRAND_PULSE|proj) "):
        run_bench(warehouse, 3, 10, date(2026, 11, 30), 1, tmp_path, True, Prices())


class History:
    """INFORMATION_SCHEMA's query history as Snowflake documents it: by_session defaults to
    the session that asks, by_user covers every session of the current user."""

    def __init__(self, queries):
        self.queries = queries  # (session, query id, start, end)

    def query(self, sql):
        function = re.search(r"information_schema\.(\w+)\(result_limit => 10000\)", sql).group(1)
        rows = [
            {
                "QUERY_ID": query_id,
                "STARTED": start,
                "ENDED": end,
                "BYTES_SCANNED": 100,
                "CLOUD_SERVICES": 0.0,
                "WAREHOUSE_SIZE": "X-Small",
            }
            for session, query_id, start, end in self.queries
            if f"'{query_id}'" in sql
            and (function == "query_history_by_user" or session == "asking")
        ]
        names = ["QUERY_ID", "STARTED", "ENDED", "BYTES_SCANNED", "CLOUD_SERVICES"]
        table = pa.table({n: [r[n] for r in rows] for n in [*names, "WAREHOUSE_SIZE"]})
        return table, QueryStats(seconds=0.0)

    def close(self):
        pass


@pytest.fixture
def snowflake_bench(tmp_path, monkeypatch):
    queries = [("dbt", "q1", 0.0, 2.0), ("loader", "q2", 200.0, 203.0)]
    monkeypatch.setattr(bench, "open_session", lambda spec: History(queries))
    return Bench("snowflake", 3, 10, date(2026, 11, 30), 1, tmp_path, Prices())


def test_snowflake_cost_counts_queries_of_other_sessions(snowflake_bench):
    phase = Phase("full_refresh")
    snowflake_bench.snowflake_history(phase, ["q1", "q2"])
    assert phase.warehouse_seconds == 5.0 and phase.bytes_scanned == 200
    # two resumes with a 60 s idle tail each: 62 s and 63 s of an X-Small
    assert phase.estimated_usd == pytest.approx(125 / 3600 * 3.0)


def test_a_query_missing_from_the_history_is_an_error_not_free(snowflake_bench):
    with pytest.raises(RuntimeError, match=r"incremental: 1 of 2 queries .*\['q9'\]"):
        snowflake_bench.snowflake_history(Phase("incremental"), ["q1", "q9"])


def test_the_snowflake_load_is_part_of_the_run_total(snowflake_bench, monkeypatch):
    class Connection:
        def close(self):
            pass

    class Loaded:
        query_ids = ("q2",)

    monkeypatch.setattr("pulse.warehouses.snowflake_connection", lambda role: Connection())
    monkeypatch.setattr("pulse.snowflake_load.load", lambda con, lake: Loaded())
    snowflake_bench.load_snowflake("load_full")
    assert [p.name for p in snowflake_bench.phases] == ["load_full"]
    assert snowflake_bench.phases[0].warehouse_seconds == 3.0
    assert snowflake_bench.sf_intervals == [(200.0, 203.0)]


def test_a_snowflake_session_remembers_what_it_ran():
    class Cursor:
        sfqid = None

        def execute(self, sql):
            self.sfqid = f"id of {sql}"

        def fetch_arrow_all(self, force_return_table):
            return pa.table({"N": [1]})

    class Connection:
        def cursor(self):
            return Cursor()

    session = SnowflakeSession(connection=Connection())
    session.query("a")
    session.query("b")
    assert session.query_ids == ["id of a", "id of b"]
