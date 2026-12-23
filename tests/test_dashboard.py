"""The dashboard script run headless (streamlit AppTest) on a small hand-made gold layer."""

import json
from datetime import date, timedelta
from pathlib import Path

import duckdb
import pyarrow as pa
import pytest

st = pytest.importorskip("streamlit")
from streamlit.testing.v1 import AppTest  # noqa: E402

APP = Path(__file__).resolve().parents[1] / "dashboard" / "app.py"
LAST = date(2026, 11, 30)
BRANDS = ["Adidas", "ASICS", "New Balance", "Nike", "Puma", "Reebok"]


def warehouse(path, share_until=LAST, incomplete=()):
    """Six brands, Nike with half of the views. The share table ends on `share_until`;
    `incomplete` days have no share and no row for Nike, as fct_share_of_attention has it."""
    con = duckdb.connect(str(path))
    con.execute("create schema config; create schema gold")
    con.execute(
        "create table config.brands (brand_id varchar, brand_name varchar, category varchar, "
        "is_active boolean)"
    )
    con.execute(
        "create table gold.fct_brand_daily (brand_id varchar, view_date date, views bigint, "
        "_loaded_at timestamptz)"
    )
    con.execute(
        "create table gold.fct_share_of_attention (brand_id varchar, brand_name varchar, "
        "category varchar, view_date date, views bigint, share_of_attention double, "
        "views_7d_avg double, share_7d_avg double, views_wow_change double)"
    )
    con.execute(
        "create table gold.fct_buzz_events (brand_id varchar, brand_name varchar, "
        "category varchar, view_date date, views bigint, baseline_views double, lift double, "
        "z_score double)"
    )
    for name in BRANDS:
        brand, views = name.lower().replace(" ", "_"), 500 if name == "Nike" else 100
        con.execute("insert into config.brands values (?, ?, 'sportswear', true)", [brand, name])
        for day in (LAST - timedelta(days=i) for i in range(40)):
            if name == "Nike" and day in incomplete:
                continue
            con.execute(
                "insert into gold.fct_brand_daily values (?, ?, ?, '2026-12-01 06:00:00+00')",
                [brand, day, views],
            )
            if day <= share_until:
                share = None if day in incomplete else views / 1000
                con.execute(
                    "insert into gold.fct_share_of_attention "
                    "values (?, ?, 'sportswear', ?, ?, ?, ?, ?, 0)",
                    [brand, name, day, views, share, views, share],
                )
    con.close()


@pytest.fixture
def app(tmp_path, monkeypatch):
    path = tmp_path / "warehouse.duckdb"
    monkeypatch.setenv("PULSE_DUCKDB_PATH", str(path))
    monkeypatch.delenv("PULSE_BQ_PROJECT", raising=False)
    st.cache_data.clear()  # shared by every run in this process, whatever the file

    def run(**gold):
        warehouse(path, **gold)
        return AppTest.from_file(str(APP), default_timeout=60).run()

    return run


def headline(at):
    return at.caption[0].value, [(m.label, m.value, m.delta) for m in at.metric]


def test_a_sixth_brand_of_a_category_can_be_selected(app):
    at = app()
    assert not at.exception
    [brand] = [s for s in at.selectbox if s.label == "Brand"]
    assert brand.options[5] == "Reebok"
    brand.select("Reebok").run()
    assert not at.exception


@pytest.mark.parametrize(
    "gold",
    [
        # the leader's last day has not arrived
        {"incomplete": (LAST,)},
        # a build that failed after fct_brand_daily and before the share table
        {"share_until": LAST - timedelta(days=1)},
    ],
    ids=["incomplete last day", "share table behind"],
)
def test_the_headline_covers_seven_whole_days(app, gold):
    caption, tiles = headline(app(**gold))
    assert "Data through 29 Nov 2026" in caption
    assert tiles[0] == ("Category views, last 7 days", "7,000", "+0.0% vs previous week")
    assert tiles[1][:2] == ("Attention leader, 7-day share", "Nike \u00b7 50%")


def test_a_category_without_one_whole_day_says_so(app):
    at = app(incomplete=tuple(LAST - timedelta(days=i) for i in range(40)))
    assert not at.exception and not at.metric
    assert "No day has data for every brand" in at.info[0].value


def fields(spec):
    """Every column a Vega-Lite spec reads, wherever it is nested."""
    if isinstance(spec, list):
        return set().union(*map(fields, spec))
    if not isinstance(spec, dict):
        return set()
    own = {spec["field"]} if isinstance(spec.get("field"), str) else set()
    own |= set(spec.get("fields", [])) | set(spec.get("groupby", []))
    return own.union(*map(fields, spec.values()))


def test_the_charts_read_columns_their_data_has(app):
    """Streamlit rewrites names in the spec it sends to the browser, so a chart can come out
    empty without an exception: compare the spec as sent with the data as sent."""
    charts = app().get("arrow_vega_lite_chart")
    assert len(charts) == 2
    pivoted = {name.lower().replace(" ", "_") for name in BRANDS}
    for chart in charts:
        columns = set()
        for dataset in chart.proto.datasets:
            columns |= set(pa.ipc.open_stream(dataset.data.data).schema.names)
        read = fields(json.loads(chart.proto.spec))
        assert read and read <= columns | pivoted
