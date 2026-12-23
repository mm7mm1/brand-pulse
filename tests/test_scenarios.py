"""End-to-end scenarios on DuckDB: the real ingestion writes a synthetic lake, the real dbt
project builds it, and the reconciliation compares builds. Each test is one edge case the
pipeline must either absorb (same output as a clean rebuild) or reject loudly.

These run dbt in-process (~1-2 s per build) and need dbt-duckdb, as in CI.
"""

from __future__ import annotations

from collections.abc import Callable
from datetime import UTC, date, datetime, time, timedelta
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import pytest

pytest.importorskip("dbt.adapters.duckdb")

from dbt.cli.main import dbtRunner  # noqa: E402

from pulse.config import REPO_ROOT, load_brands  # noqa: E402
from pulse.ingest import run  # noqa: E402
from pulse.lake import Lake  # noqa: E402
from pulse.reconcile import SPECS, Report, reconcile  # noqa: E402
from pulse.synthetic import SyntheticClient  # noqa: E402
from pulse.warehouses import DuckDBSession  # noqa: E402

TRANSFORM = REPO_ROOT / "transform"
END = date(2026, 11, 30)
START = END - timedelta(days=89)


class Workspace:
    def __init__(self, root: Path, monkeypatch: pytest.MonkeyPatch):
        self.root, self.lake = root, root / "lake"
        monkeypatch.setenv("PULSE_LAKE_URI", str(self.lake))
        monkeypatch.setenv("DBT_TARGET", "duckdb")
        self.monkeypatch = monkeypatch

    def ingest(self, start: date, end: date, adjust: Callable | None = None) -> None:
        """A run on the morning after `end`: the clock, and _loaded_at with it, moves on
        between two ingestions as it does in production."""
        now = datetime.combine(end + timedelta(days=1), time(6), UTC)
        run(
            load_brands(), SyntheticClient(adjust=adjust), Lake(str(self.lake)), start, end, now=now
        )

    def dbt(self, db: str, *args: str):
        self.monkeypatch.setenv("PULSE_DUCKDB_PATH", str(self.root / db))
        return dbtRunner().invoke(
            [
                *args,
                "--project-dir", str(TRANSFORM),
                "--profiles-dir", str(TRANSFORM),
                "--target-path", str(self.root / "target"),
                "--log-path", str(self.root / "logs"),
                "--quiet",
            ]
        )  # fmt: skip

    def build(self, db: str, *extra: str) -> None:
        res = self.dbt(db, "build", *extra)
        assert res.success, f"dbt build failed: {failed(res)}"

    def reconcile(self, a: str, b: str, specs=SPECS) -> Report:
        left = DuckDBSession(str(self.root / a), read_only=False)
        right = DuckDBSession(str(self.root / b), read_only=False)
        try:
            return reconcile(left, right, specs, a, b)
        finally:
            left.close()
            right.close()

    def rows(self, db: str, sql: str) -> list[tuple]:
        with duckdb.connect(str(self.root / db)) as con:
            return con.execute(sql).fetchall()

    def drop_from(self, brand: str, day: date) -> None:
        """The brand's files as they are when its days from `day` on have not arrived."""
        for month in {f"{day + timedelta(days=d):%Y-%m}" for d in range((END - day).days + 1)}:
            self.rewrite_slice(brand, month, lambda t: t.filter(pc.less(t["date"], day)))

    def slice_path(self, brand: str, month: str) -> Path:
        return self.lake / "pageviews" / f"month={month}" / f"{brand}.parquet"

    def rewrite_slice(self, brand: str, month: str, change: Callable[[pa.Table], pa.Table]):
        path = self.slice_path(brand, month)
        pq.write_table(change(pq.ParquetFile(path).read()), path)


def failed(res) -> set[str]:
    nodes = getattr(res.result, "results", None) or []
    return {r.node.name for r in nodes if str(r.status) in ("fail", "error")}


def spec(table: str):
    return [s for s in SPECS if s.table == table]


@pytest.fixture
def ws(tmp_path, monkeypatch) -> Workspace:
    w = Workspace(tmp_path, monkeypatch)
    w.ingest(START, END - timedelta(days=5))
    return w


def test_incremental_runs_equal_a_full_rebuild(ws):
    ws.build("a.duckdb")

    # Late-arriving data: five new days, and the source restates the three days it had
    # already published - all inside the incremental lookback
    restated = {END - timedelta(days=d) for d in (5, 6, 7)}
    ws.ingest(END - timedelta(days=7), END, adjust=lambda a, d, v: v + 100 if d in restated else v)
    ws.build("a.duckdb")
    ws.build("b.duckdb", "--full-refresh")
    report = ws.reconcile("a.duckdb", "b.duckdb")
    assert report.ok, report.to_markdown()

    # An empty batch: nothing new in the lake, an incremental run changes nothing
    ws.build("a.duckdb")
    assert ws.reconcile("a.duckdb", "b.duckdb").ok


def test_correction_older_than_the_lookback_is_found_and_fixed_by_full_refresh(ws):
    ws.build("a.duckdb")
    corrected_day = END - timedelta(days=40)

    def correct(table: pa.Table) -> pa.Table:
        views = pc.if_else(pc.equal(table["date"], corrected_day), 999_999, table["views"])
        return table.set_column(table.schema.get_field_index("views"), "views", views)

    ws.rewrite_slice("nike", f"{corrected_day:%Y-%m}", correct)
    # incremental: the window does not reach day -40, and the build says so
    res = ws.dbt("a.duckdb", "build")
    assert not res.success and failed(res) == {"assert_history_matches_the_lake"}
    ws.build("b.duckdb", "--full-refresh")

    report = ws.reconcile("a.duckdb", "b.duckdb", spec("fct_brand_daily"))
    values = {c.name: c for c in report.tables[0].checks}["values"]
    assert not values.ok
    assert values.sample[0]["brand_id"] == "nike"
    assert values.sample[0]["view_date"] == corrected_day
    assert values.sample[0]["right_value"] == 999_999

    ws.build("a.duckdb", "--full-refresh")
    assert ws.reconcile("a.duckdb", "b.duckdb").ok


def test_incremental_duckdb_run_reads_only_the_recent_lake_folders(ws):
    ws.build("a.duckdb")
    ws.ingest(END - timedelta(days=4), END)
    ws.build("a.duckdb")
    compiled = next((ws.root / "target" / "compiled").rglob("fct_brand_daily.sql")).read_text()
    last_built = END - timedelta(days=5)
    window_month = (last_built - timedelta(days=3)).strftime("%Y-%m")
    assert f"_lake_month >= '{window_month}'" in compiled


def test_a_registry_edit_fails_until_a_full_refresh(ws):
    ws.build("a.duckdb")
    con = duckdb.connect(str(ws.root / "a.duckdb"))
    con.execute("update config.brands set category = 'apparel' where brand_id = 'nike'")
    con.close()
    # dbt test, not build: build would reseed the registry from the repository's CSV
    res = ws.dbt("a.duckdb", "test", "--select", "assert_marts_match_the_registry")
    assert not res.success and failed(res) == {"assert_marts_match_the_registry"}


def test_duplicate_records_fail_the_build_and_are_named(ws):
    month = f"{END:%Y-%m}"
    copy = ws.slice_path("nike", month).with_name("nike_copy.parquet")
    pq.write_table(pq.ParquetFile(ws.slice_path("nike", month)).read(), copy)

    res = ws.dbt("a.duckdb", "build")
    assert not res.success
    assert any(n.startswith("unique_key_stg_wiki__pageviews") for n in failed(res))


def test_a_missing_day_fails_the_build(ws):
    gap = END - timedelta(days=20)
    ws.rewrite_slice("puma", f"{gap:%Y-%m}", lambda t: t.filter(pc.not_equal(t["date"], gap)))
    res = ws.dbt("a.duckdb", "build")
    assert "assert_no_missing_days" in failed(res)


def test_a_brand_that_stopped_loading_fails_the_build(ws):
    ws.build("a.duckdb")
    ws.ingest(END - timedelta(days=4), END)
    ws.drop_from("puma", END - timedelta(days=4))
    res = ws.dbt("a.duckdb", "build")
    assert failed(res) == {"assert_active_brands_are_current"}

    # The build stopped before the first mart: all of them still end on the same earlier day
    last_days = ws.rows(
        "a.duckdb",
        "select max(view_date) from gold.fct_brand_daily union all "
        "select max(view_date) from gold.fct_share_of_attention",
    )
    assert last_days == [(END - timedelta(days=5),)] * 2

    # and the brand's return needs no full refresh
    ws.ingest(END - timedelta(days=2), END)
    ws.build("a.duckdb")
    ws.build("b.duckdb", "--full-refresh")
    assert ws.reconcile("a.duckdb", "b.duckdb").ok


def test_unexpected_null_fails_the_build(ws):
    month = f"{END:%Y-%m}"

    def null_first(table: pa.Table) -> pa.Table:
        views = pa.array([None] + table["views"].to_pylist()[1:], pa.int64())
        return table.set_column(table.schema.get_field_index("views"), "views", views)

    ws.rewrite_slice("nike", month, null_first)
    res = ws.dbt("a.duckdb", "build")
    assert "not_null_stg_wiki__pageviews_views" in failed(res)


def test_added_lake_column_is_ignored_and_output_unchanged(ws):
    ws.build("b.duckdb")
    month = f"{END:%Y-%m}"
    ws.rewrite_slice(
        "nike", month, lambda t: t.append_column("new_metric", pa.array([1] * t.num_rows))
    )
    ws.build("a.duckdb", "--full-refresh")
    assert ws.reconcile("a.duckdb", "b.duckdb").ok


def test_repeated_ingestion_is_idempotent(ws):
    files = sorted((ws.lake / "pageviews").rglob("*.parquet"))

    def data(f: Path) -> pa.Table:  # _run_id identifies the run that wrote the slice
        return pq.ParquetFile(f).read().drop_columns(["_run_id"])

    before = {f: data(f) for f in files}
    ws.build("b.duckdb")
    ws.ingest(START, END - timedelta(days=5))  # the same run again
    assert sorted((ws.lake / "pageviews").rglob("*.parquet")) == files
    assert all(data(f).equals(t) for f, t in before.items())
    ws.build("a.duckdb")
    assert ws.reconcile("a.duckdb", "b.duckdb").ok


def test_a_late_brand_leaves_its_category_without_a_share_until_it_arrives(ws):
    ws.build("a.duckdb")
    ws.ingest(END - timedelta(days=4), END)
    ws.drop_from("puma", END)  # answered 429, or its last day is not published yet
    ws.build("a.duckdb")

    last_day = ws.rows(
        "a.duckdb",
        "select category, count(*), count(share_of_attention), count(share_7d_avg), "
        "count(views_7d_avg) from gold.fct_share_of_attention "
        f"where view_date = date '{END}' group by category order by category",
    )
    assert last_day == [
        ("ai_assistants", 5, 5, 5, 5),
        ("sportswear", 4, 0, 0, 4),  # the four that arrived keep their views, not a share
        ("streaming", 5, 5, 5, 5),
    ]
    [(day_before,)] = ws.rows(
        "a.duckdb",
        "select count(share_7d_avg) from gold.fct_share_of_attention "
        f"where category = 'sportswear' and view_date = date '{END - timedelta(days=1)}'",
    )
    assert day_before == 5

    # The incomplete day is the same in a full rebuild, and the next run completes it
    ws.build("b.duckdb", "--full-refresh")
    assert ws.reconcile("a.duckdb", "b.duckdb").ok
    ws.ingest(END - timedelta(days=2), END)
    ws.build("a.duckdb")
    ws.build("b.duckdb", "--full-refresh")
    report = ws.reconcile("a.duckdb", "b.duckdb")
    assert report.ok, report.to_markdown()
    [(without_share,)] = ws.rows(
        "a.duckdb",
        "select count(*) from gold.fct_share_of_attention where share_of_attention is null",
    )
    assert without_share == 0


def test_a_retired_brand_does_not_hold_back_its_category(ws):
    ws.build("a.duckdb")
    ws.ingest(END - timedelta(days=4), END)
    ws.drop_from("puma", END - timedelta(days=4))
    ws.rows("a.duckdb", "update config.brands set is_active = false where brand_id = 'puma'")
    ws.build("a.duckdb", "--exclude", "resource_type:seed")  # the seed would reactivate it
    [(shares,)] = ws.rows(
        "a.duckdb",
        "select count(share_of_attention) from gold.fct_share_of_attention "
        f"where category = 'sportswear' and view_date = date '{END}'",
    )
    assert shares == 4


def test_seven_day_averages_start_with_seven_days_and_the_weekly_change_with_two_weeks(ws):
    ws.build("a.duckdb")
    first_days = ws.rows(
        "a.duckdb",
        """
        select distinct
            min(view_date) filter (views_7d_avg is not null) - min(view_date),
            min(view_date) filter (share_7d_avg is not null) - min(view_date),
            min(view_date) filter (views_wow_change is not null) - min(view_date)
        from gold.fct_share_of_attention group by brand_id
        """,
    )
    assert first_days == [(6, 6, 13)]


@pytest.mark.parametrize(("days_behind", "stale"), [(1, False), (3, False), (4, True), (20, True)])
def test_freshness_fails_when_the_source_stops_publishing(ws, days_behind, stale):
    # Fetched a moment ago, so _loaded_at is fresh in every case
    today = datetime.now(UTC).date()
    last = today - timedelta(days=days_behind)
    for f in ws.lake.rglob("*.parquet"):
        f.unlink()
    run(
        load_brands(),
        SyntheticClient(),
        Lake(str(ws.lake)),
        last - timedelta(days=5),
        last,
        now=datetime.now(UTC),
    )
    for f in (ws.lake / "pageviews").rglob("*.parquet"):
        table = pq.ParquetFile(f).read()
        pq.write_table(table.filter(pc.less_equal(table["date"], last)), f)

    res = ws.dbt("a.duckdb", "source", "freshness")
    assert failed(res) == ({"pageviews_days"} if stale else set())
    assert res.success is not stale
