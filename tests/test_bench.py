from datetime import date

import pytest

from pulse.bench import Phase, Prices, run_bench, to_markdown
from pulse.warehouses import open_session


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
