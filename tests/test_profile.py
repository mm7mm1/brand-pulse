"""Hierarchical reconciliation: partition profiles, canonical checksums, drill-down."""

import random
import uuid
from dataclasses import replace
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal

import duckdb
import pyarrow as pa
import pytest
import sqlglot

from pulse import profile as pf
from pulse.reconcile import Options, TableSpec, reconcile
from pulse.warehouses import DuckDBSession

SPEC = TableSpec(
    "gold",
    "fct",
    key=("brand_id", "view_date"),
    dimensions=("category",),
    measures=("views", "share", "lift"),
    timestamps=("_loaded_at",),
    abs_tolerance={"lift": 0.01},
)
HIER = Options(mode="hierarchical")
FULL = Options(mode="full")
LOADED = datetime(2026, 11, 10, 6, tzinfo=UTC)


def table(days=30, brands=("adidas", "nike", "puma", "reebok")):
    rows = [
        {
            "brand_id": b,
            "category": "sportswear",
            "view_date": date(2026, 10, 1) + timedelta(days=d),
            "views": 100 * (i + 1) + d,
            "share": (i + 1) / 10 + d / 1000,
            "lift": round(1 + d / 7, 2),
            "_loaded_at": LOADED,
        }
        for d in range(days)
        for i, b in enumerate(brands)
    ]
    return pa.Table.from_pylist(
        rows,
        pa.schema(
            [
                ("brand_id", pa.string()),
                ("category", pa.string()),
                ("view_date", pa.date32()),
                ("views", pa.int64()),
                ("share", pa.float64()),
                ("lift", pa.float64()),
                ("_loaded_at", pa.timestamp("us", tz="UTC")),
            ]
        ),
    )


def session(tmp_path, name, data, schema="gold", relation="fct"):
    path = str(tmp_path / f"{name}-{uuid.uuid4().hex[:8]}.duckdb")
    con = duckdb.connect(path)
    con.execute(f"create schema {schema}")
    con.register("data", data)
    con.execute(f"create table {schema}.{relation} as select * from data")
    con.close()
    return DuckDBSession(path)


def run(tmp_path, left, right, options=HIER, spec=SPEC):
    report = reconcile(
        session(tmp_path, "l", left), session(tmp_path, "r", right), [spec], options=options
    )
    t = report.tables[0]
    return t, {c.name: c for c in t.checks}


def edit(data, row, column, value):
    values = data.column(column).to_pylist()
    values[row] = value
    i = data.column_names.index(column)
    return data.set_column(i, data.schema.field(i), pa.array(values, data.schema.field(i).type))


# --- canonical serialisation --------------------------------------------------------------


def test_duckdb_reproduces_the_reference_checksum():
    result = duckdb.connect().execute(pf.self_test_sql(pf.Dialect("duckdb"))).arrow()
    assert pf.self_test_passes(result) == (True, "canonical checksum matches the reference")


def test_canonical_text_keeps_null_empty_and_precision_apart():
    assert pf.canonical_row([None]) != pf.canonical_row([""])
    assert pf.canonical_row(["a|b"]) != pf.canonical_row(["a", "b"])
    assert pf.canonical_text(Decimal("1.5"), "decimal", 2) == "150"
    assert pf.canonical_text(Decimal("1.50"), "decimal", 2) == "150"
    assert pf.canonical_text(date(1969, 12, 31), "date") == "-1"
    naive = datetime(2026, 1, 1, 12)
    aware = datetime(2026, 1, 1, 14, tzinfo=UTC) - timedelta(hours=2)
    assert pf.canonical_text(naive, "timestamp") == pf.canonical_text(aware, "timestamp")
    with pytest.raises(ValueError):
        pf.canonical_text(0.1, "float")


@pytest.mark.parametrize("kind", ["duckdb", "bigquery", "snowflake"])
def test_generated_sql_parses_in_its_dialect(kind):
    d = pf.Dialect(kind)
    plan = pf.Plan(
        key=(pf.Column("brand_id", "string"), pf.Column("view_date", "date")),
        hashed=(
            pf.Column("_loaded_at", "timestamp"),
            pf.Column("brand_id", "string"),
            pf.Column("price", "decimal", 2),
            pf.Column("view_date", "date"),
            pf.Column("views", "integer"),
        ),
        floats=("share",),
        all_columns=("_loaded_at", "brand_id", "price", "share", "view_date", "views"),
        partition="view_date",
    )
    for sql in (
        pf.profile_sql(d, "gold.fct", plan),
        pf.profile_sql(d, "gold.fct", pf.Plan(**{**vars(plan), "partition": None})),
        pf.profile_sql(d, "gold.fct", pf.Plan(**{**vars(plan), "grain": "month"})),
        pf.self_test_sql(d),
        "select * from gold.fct where " + pf.partition_filter(d, plan, [1, 2]),
    ):
        sqlglot.parse_one(sql, read=kind)


# --- hierarchical comparison ----------------------------------------------------------------


def test_identical_tables_move_only_the_profiles(tmp_path):
    t, checks = run(tmp_path, table(), table())
    assert t.ok and t.mode == "hierarchical"
    assert t.rows_fetched == 2 * 30  # one profile row per day and side, no data rows
    assert checks["partitions"].message == "all 30 agree"


def test_changed_string_is_found_by_checksum_and_named(tmp_path):
    right = edit(table(), 41, "category", "footwear")  # row 41: day 10, nike
    t, checks = run(tmp_path, table(), right)
    assert not checks["partitions"].ok
    assert checks["partitions"].sample == [{"partition": "2026-10-11", "reasons": "checksum"}]
    [diff] = checks["values"].sample
    assert (diff["column_name"], diff["brand_id"], diff["left_value"], diff["right_value"]) == (
        "category",
        "nike",
        "sportswear",
        "footwear",
    )
    assert t.rows_fetched == 2 * 30 + 2 * 4  # profiles plus one drilled day on each side


def test_float_tolerance_absorbs_rounding_but_not_real_change(tmp_path):
    lift = table().column("lift").to_pylist()
    _, checks = run(tmp_path, table(), edit(table(), 5, "lift", lift[5] + 0.01))
    assert checks["partitions"].ok
    _, checks = run(tmp_path, table(), edit(table(), 5, "lift", lift[5] + 0.5))
    assert "aggregates of lift" in checks["partitions"].sample[0]["reasons"]
    assert not checks["values"].ok


def test_floats_swapped_between_rows_of_one_day_are_noticed(tmp_path):
    share = table().column("share").to_pylist()
    right = edit(edit(table(), 0, "share", share[1]), 1, "share", share[0])
    _, checks = run(tmp_path, table(), right)
    assert checks["partitions"].sample == [
        {"partition": "2026-10-01", "reasons": "aggregates of share"}
    ]
    assert len(checks["values"].sample) == 2


def test_duplicate_and_missing_rows(tmp_path):
    base = table()
    right = pa.concat_tables([base.slice(0, 7), base.slice(8), base.slice(3, 1)])
    _, checks = run(tmp_path, base, right)
    assert not checks["primary_key_right"].ok
    assert checks["primary_key_right"].message == "1 duplicated rows, 0 null keys"
    assert checks["missing_rows"].sample == [
        {"side": "left only", "brand_id": "reebok", "view_date": date(2026, 10, 2)}
    ]


def test_null_and_empty_string_differ(tmp_path):
    _, checks = run(tmp_path, edit(table(), 2, "category", ""), edit(table(), 2, "category", None))
    assert not checks["nulls"].ok
    assert "nulls in category" in checks["partitions"].sample[0]["reasons"]


def test_time_zone_decimal_scale_and_column_order_do_not_matter(tmp_path):
    left = table().append_column("price", pa.array([Decimal("1.5")] * 120, pa.decimal128(10, 1)))
    right = table().append_column("price", pa.array([Decimal("1.50")] * 120, pa.decimal128(12, 2)))
    naive = pa.array([LOADED.replace(tzinfo=None)] * 120, pa.timestamp("us"))
    left = left.set_column(left.column_names.index("_loaded_at"), "_loaded_at", naive)
    right = right.select(list(reversed(right.column_names)))
    t, checks = run(tmp_path, left, right)
    assert t.ok, [c for c in t.checks if not c.ok]


def test_a_table_without_dates_is_bucketed_by_key(tmp_path):
    spec = TableSpec("config", "brands", key=("brand_id",), partition=None, buckets=4)
    brands = pa.table({"brand_id": [f"b{i}" for i in range(40)], "category": ["x"] * 40})
    changed = edit(brands, 17, "category", "y")
    left, right = (
        session(tmp_path, "l", brands, "config", "brands"),
        session(tmp_path, "r", changed, "config", "brands"),
    )
    [t] = reconcile(left, right, [spec], options=HIER).tables
    checks = {c.name: c for c in t.checks}
    assert checks["partitions"].message.startswith("1 of ")
    assert checks["values"].sample[0]["brand_id"] == "b17"


@pytest.mark.parametrize("grain", ["day", "month"])
def test_a_null_date_is_a_partition_of_its_own_and_reported_as_a_null_key(tmp_path, grain):
    spec = replace(SPEC, grain=grain)
    _, checks = run(tmp_path, table(), edit(table(), 5, "view_date", None), spec=spec)
    assert not checks["primary_key_right"].ok
    assert checks["primary_key_right"].message == "0 duplicated rows, 1 null keys"
    reasons = {s["partition"]: s["reasons"] for s in checks["partitions"].sample}
    assert reasons["null view_date"] == "only right"
    assert checks["missing_rows"].message.startswith("1 only left, 1 only right")


def test_build_history_columns_are_left_out_of_the_checksum(tmp_path):
    spec = replace(SPEC, build_history=("_loaded_at",))
    later = edit(table(), 9, "_loaded_at", LOADED + timedelta(days=1))
    assert not run(tmp_path, table(), later)[0].ok
    t, _ = run(tmp_path, table(), later, spec=spec)
    assert t.ok and t.mode == "hierarchical"
    assert t.notes == ["values of _loaded_at not compared: they record when each side was built"]
    unset = edit(table(), 9, "_loaded_at", None)
    assert not run(tmp_path, table(), unset, spec=spec)[1]["nulls"].ok


def test_a_failed_self_test_falls_back_to_full(tmp_path, monkeypatch):
    monkeypatch.setattr(pf, "expected_self_test", lambda: (0, 0, 0))
    t, _ = run(tmp_path, table(), table())
    assert t.mode == "full" and t.ok
    assert "checksum self-test failed" in t.notes[0]


def test_exact_mode_rejects_float_noise_that_tolerance_accepts(tmp_path):
    share = table().column("share").to_pylist()
    noisy = edit(table(), 9, "share", share[9] * (1 + 1e-12))
    assert run(tmp_path, table(), noisy)[0].ok
    t, checks = run(tmp_path, table(), noisy, Options(exact=True))
    assert t.mode == "full" and not checks["values"].ok


def test_auto_compares_small_tables_in_full(tmp_path):
    t, _ = run(tmp_path, table(), table(), Options(mode="auto", full_threshold_rows=1000))
    assert t.mode == "full"
    t, _ = run(tmp_path, table(), table(), Options(mode="auto", full_threshold_rows=10))
    assert t.mode == "hierarchical"


@pytest.mark.parametrize("seed", range(12))
def test_both_modes_reach_the_same_verdict_and_keys(tmp_path, seed):
    rng = random.Random(seed)
    base = table()
    right = base
    for _ in range(rng.randint(0, 3)):
        row = rng.randrange(right.num_rows)
        kind = rng.choice(["views", "category", "share", "delete", "duplicate"])
        if kind == "views":
            right = edit(right, row, "views", right.column("views")[row].as_py() + 1)
        elif kind == "category":
            right = edit(right, row, "category", "other")
        elif kind == "share":
            right = edit(right, row, "share", right.column("share")[row].as_py() + 0.25)
        elif kind == "delete":
            right = pa.concat_tables([right.slice(0, row), right.slice(row + 1)])
        else:
            right = pa.concat_tables([right, right.slice(row, 1)])
    (tmp_path / "f").mkdir()
    (tmp_path / "h").mkdir()
    full, fchecks = run(tmp_path / "f", base, right, FULL)
    hier, hchecks = run(tmp_path / "h", base, right, HIER)
    assert full.ok == hier.ok

    def keys(checks):
        return sorted(
            (r["brand_id"], r["view_date"])
            for name in ("missing_rows", "values")
            for r in checks[name].sample
        )

    assert keys(fchecks) == keys(hchecks)
