"""The dbt project compiles for every warehouse, and the compiled SQL parses in that
warehouse's dialect - checked without credentials (see tests/compile_offline.py).

A parser is not the warehouse: this catches syntax a dialect does not have (Snowflake has
no named WINDOW clause, for one), not semantics such as result types or rounding.
"""

from __future__ import annotations

import os
import re
import subprocess
import sys
from datetime import date
from pathlib import Path

import pytest

sqlglot = pytest.importorskip("sqlglot")
pytest.importorskip("dbt.adapters.snowflake")
pytest.importorskip("dbt.adapters.bigquery")
pytest.importorskip("dbt.adapters.duckdb")

from sqlglot.errors import ErrorLevel  # noqa: E402

COMPILER = Path(__file__).with_name("compile_offline.py")
TARGETS = ["duckdb", "bigquery", "snowflake"]


@pytest.fixture(scope="module", params=TARGETS)
def compiled(request, tmp_path_factory) -> tuple[str, Path]:
    target = request.param
    out = tmp_path_factory.mktemp(f"compiled-{target}")
    env = {"PULSE_DUCKDB_PATH": str(out / "offline.duckdb")}
    subprocess.run(
        [sys.executable, str(COMPILER), target, str(out), "--incremental"],
        check=True,
        capture_output=True,
        env={**os.environ, **env},
    )
    return target, out / "compiled" / "brand_pulse"


def test_every_model_and_test_parses_in_its_dialect(compiled):
    target, root = compiled
    files = sorted(root.rglob("*.sql"))
    assert len(files) >= 20  # 5 models plus their data tests
    for path in files:
        sqlglot.parse(path.read_text(), read=target, error_level=ErrorLevel.RAISE)


def test_incremental_branch_is_rendered(compiled):
    _, root = compiled
    sql = (root / "models/marts/fct_brand_daily.sql").read_text()
    # the lookback filter reads the model's own table: `from <db>.gold.fct_brand_daily`
    assert "where view_date >=" in sql
    assert re.search(r"from\s+\S*gold\S*fct_brand_daily", sql)


def test_doubles_are_64_bit_everywhere(compiled):
    target, root = compiled
    sql = (root / "models/marts/fct_share_of_attention.sql").read_text()
    assert ("float64" if target == "bigquery" else "as double") in sql
    assert "as float)" not in sql  # FLOAT is single precision on DuckDB


def test_named_window_clause_is_rejected_by_snowflake_parser():
    # The guard the test above relies on: the original fct_buzz_events used this syntax
    with pytest.raises(sqlglot.errors.ParseError):
        sqlglot.parse_one(
            "select avg(x) over w from t window w as (order by d)",
            read="snowflake",
            error_level=ErrorLevel.RAISE,
        )


@pytest.mark.parametrize("dialect", TARGETS)
def test_benchmark_queries_are_portable(dialect):
    from pulse.bench import representative_queries

    class Refs:
        kind = dialect

        def table_ref(self, schema, table):
            return f"{schema}.{table}"

    for sql in representative_queries(Refs(), date(2026, 11, 30)).values():
        sqlglot.parse_one(sql, read=dialect, error_level=ErrorLevel.RAISE)
