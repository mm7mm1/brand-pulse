from dataclasses import replace
from datetime import UTC, date, datetime, timedelta, timezone
from decimal import Decimal

import pyarrow as pa
import pytest

from pulse.reconcile import SPECS, TableSpec, compare, normalize, select_specs

SPEC = TableSpec(
    "gold",
    "fct",
    key=("brand_id", "view_date"),
    dimensions=("category",),
    measures=("views", "share"),
    abs_tolerance={"lift": 0.01},
)
LOADED = datetime(2026, 11, 10, 6, tzinfo=UTC)


def duckdb_like(**overrides):
    """What DuckDB returns: lower-case names, BIGINT, DOUBLE, TIMESTAMPTZ."""
    columns = {
        "brand_id": ["nike", "puma", "nike"],
        "category": ["sportswear"] * 3,
        "view_date": [date(2026, 11, 1), date(2026, 11, 1), date(2026, 11, 2)],
        "views": pa.array([10, 30, 20], pa.int64()),
        "share": pa.array([0.25, 0.75, 1.0], pa.float64()),
        "lift": pa.array([1.0, 2.0, 3.0], pa.float64()),
        "_loaded_at": pa.array([LOADED] * 3, pa.timestamp("us", tz="UTC")),
    }
    columns.update(overrides)
    return pa.table(columns)


def results(checks):
    return {c.name: c for c in checks}


def test_identical_tables_pass_every_check():
    checks = compare(duckdb_like(), duckdb_like(), SPEC)
    assert [c.name for c in checks if not c.ok] == []
    assert {c.name for c in checks} == {
        "schema",
        "row_count",
        "primary_key_left",
        "primary_key_right",
        "nulls",
        "aggregates",
        "dimensions",
        "missing_rows",
        "values",
    }


def test_snowflake_types_and_casing_normalise_to_the_same_table():
    # Snowflake: upper-case identifiers, NUMBER as decimal, TIMESTAMP_TZ converted to a
    # naive UTC wall clock by the reconcile query; rows in a different order
    left = duckdb_like()
    right = pa.table(
        {
            "BRAND_ID": ["nike", "nike", "puma"],
            "CATEGORY": ["sportswear"] * 3,
            "VIEW_DATE": [date(2026, 11, 2), date(2026, 11, 1), date(2026, 11, 1)],
            "VIEWS": pa.array([Decimal(20), Decimal(10), Decimal(30)], pa.decimal128(38, 0)),
            "SHARE": pa.array([1.0, 0.25, 0.75 + 1e-15], pa.float64()),
            "LIFT": pa.array([3.0, 1.0, 2.0]),
            "_LOADED_AT": pa.array([LOADED.replace(tzinfo=None)] * 3, pa.timestamp("ns")),
        }
    )
    assert [c.name for c in compare(left, right, SPEC) if not c.ok] == []


def test_same_instant_in_another_time_zone_is_equal():
    kyiv = timezone(timedelta(hours=2))
    right = duckdb_like(
        _loaded_at=pa.array([LOADED.astimezone(kyiv)] * 3, pa.timestamp("us", tz="+02:00"))
    )
    assert results(compare(duckdb_like(), right, SPEC))["values"].ok


def test_value_difference_names_the_key_and_both_values():
    right = duckdb_like(views=pa.array([10, 30, 21], pa.int64()))
    checks = results(compare(duckdb_like(), right, SPEC))
    assert not checks["values"].ok and checks["values"].message == "differ: views (1)"
    assert checks["values"].sample == [
        {
            "column_name": "views",
            "brand_id": "nike",
            "view_date": date(2026, 11, 2),
            "left_value": 20,
            "right_value": 21,
        }
    ]
    assert not checks["aggregates"].ok
    assert checks["dimensions"].sample[0]["left_views"] == 60
    assert checks["dimensions"].sample[0]["right_views"] == 61


def test_tolerance_absorbs_rounding_but_not_real_differences():
    near = duckdb_like(lift=pa.array([1.0, 2.01, 3.0]))
    assert results(compare(duckdb_like(), near, SPEC))["values"].ok
    far = duckdb_like(lift=pa.array([1.0, 2.05, 3.0]))
    assert not results(compare(duckdb_like(), far, SPEC))["values"].ok


def test_duplicate_and_missing_rows_are_reported_with_keys():
    left = duckdb_like()
    right = pa.concat_tables([duckdb_like(), duckdb_like()]).slice(0, 4)  # nike 11-01 twice
    checks = results(compare(left, right, SPEC))
    assert checks["primary_key_left"].ok
    assert not checks["primary_key_right"].ok
    assert checks["primary_key_right"].sample == [
        {"brand_id": "nike", "view_date": date(2026, 11, 1), "n": 2}
    ]
    assert not checks["row_count"].ok

    fewer = duckdb_like().slice(0, 2)
    missing = results(compare(left, fewer, SPEC))["missing_rows"]
    assert not missing.ok and missing.message == "1 only left, 0 only right"
    assert missing.sample == [
        {"side": "left only", "brand_id": "nike", "view_date": date(2026, 11, 2)}
    ]


def test_unexpected_nulls_and_schema_additions_fail():
    nulls = duckdb_like(share=pa.array([0.25, None, 1.0], pa.float64()))
    checks = results(compare(duckdb_like(), nulls, SPEC))
    assert not checks["nulls"].ok
    assert checks["nulls"].sample == [{"column": "share", "left_nulls": 0, "right_nulls": 1}]

    added = duckdb_like().append_column("new_metric", pa.array([1, 2, 3]))
    schema = results(compare(duckdb_like(), added, SPEC))["schema"]
    assert not schema.ok and schema.message == "only right: new_metric"


def test_type_family_change_fails_schema():
    as_text = duckdb_like(views=pa.array(["10", "30", "20"]))
    schema = results(compare(duckdb_like(), as_text, SPEC))["schema"]
    assert not schema.ok and "views integer vs string" in schema.message


def test_fractional_decimals_stay_exact_and_compare_by_value():
    table = normalize(pa.table({"X": pa.array([Decimal("0.3333333")], pa.decimal128(38, 7))}))
    assert table.schema.field("x").type == pa.decimal128(38, 7)
    narrow = duckdb_like(views=pa.array([Decimal("10.5"), 30, 20], pa.decimal128(10, 1)))
    wide = duckdb_like(views=pa.array([Decimal("10.50"), 30, 20], pa.decimal128(20, 2)))
    assert all(c.ok for c in compare(narrow, wide, SPEC))
    off_by_a_cent = duckdb_like(views=pa.array([Decimal("10.51"), 30, 20], pa.decimal128(20, 2)))
    assert not results(compare(narrow, off_by_a_cent, SPEC))["values"].ok


def test_select_specs_accepts_short_and_qualified_names():
    assert select_specs(["fct_buzz_events", "gold.fct_brand_daily"]) == [SPECS[4], SPECS[2]]
    assert select_specs(None) == list(SPECS)
    with pytest.raises(ValueError, match="unknown table"):
        select_specs(["nope"])


def test_integers_match_exactly_whatever_their_size():
    # 2 in 3 billion is inside the 1e-9 relative tolerance, which is for floats only
    big = duckdb_like(views=pa.array([3_000_000_000, 30, 20], pa.int64()))
    off = duckdb_like(views=pa.array([3_000_000_002, 30, 20], pa.int64()))
    checks = results(compare(big, off, SPEC))
    assert [n for n in ("aggregates", "dimensions", "values") if checks[n].ok] == []
    assert checks["values"].message == "differ: views (1)"
    assert all(c.ok for c in compare(big, big, SPEC))

    # an absolute tolerance asked for by name still applies to an integer column
    rounded = replace(SPEC, abs_tolerance={"views": 5.0})
    assert all(c.ok for c in compare(big, off, rounded))


def test_build_history_columns_are_checked_for_nulls_but_not_for_values():
    spec = replace(SPEC, build_history=("_loaded_at",))
    stamps = pa.timestamp("us", tz="UTC")
    later = duckdb_like(_loaded_at=pa.array([LOADED + timedelta(days=1)] * 3, stamps))
    assert not results(compare(duckdb_like(), later, SPEC))["values"].ok
    assert all(c.ok for c in compare(duckdb_like(), later, spec))

    unset = duckdb_like(_loaded_at=pa.array([LOADED, None, LOADED], stamps))
    assert not results(compare(duckdb_like(), unset, spec))["nulls"].ok
    without = duckdb_like().drop_columns(["_loaded_at"])
    assert not results(compare(duckdb_like(), without, spec))["schema"].ok


def test_fetch_time_is_compared_in_staging_only():
    assert {s.name for s in SPECS if s.build_history} == {"gold.fct_brand_daily"}
