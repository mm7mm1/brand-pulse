"""Partition profiles: find where two warehouses disagree without moving their rows.

Each side computes, in its own SQL and one scan, a profile per partition (a day, a month,
or a bucket of keys):

    n, n_keys, null_keys   rows, distinct keys, rows with a null key column
    nulls__<c>             null count of every column
    h1, h2, w              checksum of the exact columns, and the sum of key weights
    <f>__count/sum/min/max/wsum   for every floating-point column

Only partitions whose profiles disagree are then fetched and compared row by row.

Checksum. A row's exact columns - integers, decimals, strings, dates, timestamps, booleans;
not floats - are serialised to one canonical string, hashed with MD5, and two 32-bit slices
of the digest are summed over the partition. MD5 is one algorithm everywhere; what differs
between engines is how a value becomes text, so the text comes from type- and
engine-specific expressions meant to produce identical strings:

    null       ~
    any other  <length in characters>:<text>, columns in name order, joined by |
    integer    decimal notation              decimal   integer at the common scale
    date       days since 1970-01-01         timestamp UTC microseconds since the epoch
    boolean    true / false                  string    verbatim (no Unicode normalisation)

The length prefix makes the encoding unambiguous whatever a string contains. That an engine
really produces these strings is not assumed: `self_test_sql` serialises fixed values on the
warehouse and the result is compared with `expected_self_test`, computed here in Python; a
session that disagrees is compared in full instead.

Floats are not hashed: two engines may differ in the last bits. They are compared through
aggregates within tolerance, including a sum weighted by a key-derived number (1..997), so
values swapped between rows of one partition are still noticed.
"""

from __future__ import annotations

import hashlib
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from typing import Any

import pyarrow as pa

EPOCH_DAY = date(1970, 1, 1)
EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
# Partition of the rows without a date: before 0001-01-01, the first date all three can hold
NULL_PARTITION = -1_000_000
WEIGHTS = 997  # key weights for the weighted float sums: 1..997
HASHED_FAMILIES = ("integer", "decimal", "string", "date", "timestamp", "boolean")


# --- canonical serialisation, the reference implementation ------------------------------


def canonical_text(value: Any, family: str, scale: int = 0) -> str | None:
    """The text a value is hashed as; None for null. Warehouses must produce the same."""
    if value is None:
        return None
    if family == "integer":
        return str(int(value))
    if family == "decimal":
        return str(int(Decimal(value).scaleb(scale)))
    if family == "date":
        return str((value - EPOCH_DAY).days)
    if family == "timestamp":
        ts = value if value.tzinfo else value.replace(tzinfo=UTC)
        delta = ts - EPOCH
        return str((delta.days * 86_400 + delta.seconds) * 1_000_000 + delta.microseconds)
    if family == "boolean":
        return "true" if value else "false"
    if family == "string":
        return str(value)
    raise ValueError(f"{family} values are not hashed")


def canonical_row(values: Sequence[str | None]) -> str:
    return "|".join("~" if v is None else f"{len(v)}:{v}" for v in values)


def digest_slices(text: str) -> tuple[int, int]:
    hexdigest = hashlib.md5(text.encode("utf-8")).hexdigest()
    return int(hexdigest[0:8], 16), int(hexdigest[8:16], 16)


# --- SQL spelling per engine --------------------------------------------------------------


@dataclass(frozen=True)
class Dialect:
    kind: str

    def int_text(self, e: str) -> str:
        return {
            "duckdb": f"cast({e} as varchar)",
            "bigquery": f"cast({e} as string)",
            "snowflake": f"to_varchar({e})",
        }[self.kind]

    def hex_md5(self, e: str) -> str:
        # BigQuery's MD5 returns bytes; the others return lower-case hex
        return f"to_hex(md5({e}))" if self.kind == "bigquery" else f"md5({e})"

    def hex_slice(self, hex_expr: str, start: int) -> str:
        """32-bit integer from 8 hex digits: summing 2^31 of them still fits an int64."""
        part = f"substr({hex_expr}, {start}, 8)"
        return {
            "duckdb": f"cast('0x' || {part} as bigint)",
            "bigquery": f"cast(concat('0x', {part}) as int64)",
            "snowflake": f"to_number(upper({part}), 'XXXXXXXX')",
        }[self.kind]

    def epoch_day(self, e: str) -> str:
        return {
            "duckdb": f"date_diff('day', date '1970-01-01', {e})",
            "bigquery": f"unix_date({e})",
            "snowflake": f"datediff('day', '1970-01-01'::date, {e})",
        }[self.kind]

    def month_start(self, e: str) -> str:
        return f"date_trunc({e}, month)" if self.kind == "bigquery" else f"date_trunc('month', {e})"

    def epoch_us(self, e: str, has_tz: bool) -> str:
        if self.kind == "duckdb":
            return f"epoch_us({e})"
        if self.kind == "bigquery":
            # TIMESTAMP is an instant; DATETIME (no zone) is read as UTC, as everywhere here
            return f"unix_micros({e})" if has_tz else f"unix_micros(timestamp({e}))"
        # Snowflake TIMESTAMP_TZ carries a per-row offset; sessions run in UTC, so naive
        # values are taken as UTC too
        return f"date_part(epoch_microsecond, convert_timezone('UTC', {e})::timestamp_ntz)"

    def decimal_text(self, e: str, scale: int) -> str:
        factor = "1" + "0" * scale  # an integer literal: exact on every engine
        return {
            "duckdb": f"cast(cast({e} * {factor} as hugeint) as varchar)",
            "bigquery": f"cast(cast({e} as bignumeric) * {factor} as string)",
            "snowflake": f"to_varchar(cast({e} * {factor} as number(38, 0)))",
        }[self.kind]

    def text(self, e: str, column: Column) -> str:
        if column.family == "integer":
            return self.int_text(e)
        if column.family == "decimal":
            return self.decimal_text(e, column.scale)
        if column.family == "date":
            return self.int_text(self.epoch_day(e))
        if column.family == "timestamp":
            return self.int_text(self.epoch_us(e, column.has_tz))
        if column.family == "boolean":
            return f"case when {e} then 'true' else 'false' end"
        return e

    def encoded(self, e: str, column: Column) -> str:
        t = self.text(e, column)
        return (
            f"case when {e} is null then '~' else {self.int_text(f'length({t})')} || ':' || {t} end"
        )

    def row_text(self, columns: Sequence[Column]) -> str:
        return " || '|' || ".join(self.encoded(c.name, c) for c in columns) or "''"


# --- what is profiled -----------------------------------------------------------------------


@dataclass(frozen=True)
class Column:
    name: str
    family: str
    scale: int = 0
    has_tz: bool = True


@dataclass(frozen=True)
class Plan:
    """The columns both sides profile, decided once from both schemas."""

    key: tuple[Column, ...]
    hashed: tuple[Column, ...]  # exact columns, name order
    floats: tuple[str, ...]
    all_columns: tuple[str, ...]
    partition: str | None  # date column, or None to bucket by key
    grain: str = "day"  # day or month
    buckets: int = 16
    tz: Mapping[str, bool] = field(default_factory=dict)

    def partition_label(self, p: int) -> str:
        if self.partition is None:
            return f"bucket {p}"
        if p == NULL_PARTITION:
            return f"null {self.partition}"
        return (EPOCH_DAY + timedelta(days=int(p))).isoformat()


def _date_partition(d: Dialect, plan: Plan) -> str:
    day = d.month_start(str(plan.partition)) if plan.grain == "month" else str(plan.partition)
    return f"coalesce({d.epoch_day(day)}, {NULL_PARTITION})"


def profile_sql(d: Dialect, ref: str, plan: Plan) -> str:
    # Internal names carry a pf_ prefix so they cannot collide with the table's columns
    cols = ", ".join(plan.all_columns)
    if plan.partition is None:
        part = f"mod({d.hex_slice('pf_kd', 1)}, {plan.buckets})"
    else:
        part = _date_partition(d, plan)
    nulls = "".join(
        f", sum(case when {c} is null then 1 else 0 end) as nulls__{c}" for c in plan.all_columns
    )
    floats = "".join(
        f", count({f}) as {f}__count, sum({f}) as {f}__sum, min({f}) as {f}__min, "
        f"max({f}) as {f}__max, sum({f} * pf_w) as {f}__wsum"
        for f in plan.floats
    )
    null_key = " or ".join(f"{k.name} is null" for k in plan.key)
    return (
        f"select pf_p as partition_id, count(*) as n, count(distinct pf_kt) as n_keys, "
        f"sum(case when {null_key} then 1 else 0 end) as null_keys, "
        f"sum({d.hex_slice('pf_hd', 1)}) as h1, sum({d.hex_slice('pf_hd', 9)}) as h2, "
        f"sum(pf_w) as w{nulls}{floats} "
        f"from (select {part} as pf_p, mod({d.hex_slice('pf_kd', 9)}, {WEIGHTS}) + 1 as pf_w, * "
        f"from (select {cols}, pf_kt, {d.hex_md5('pf_rt')} as pf_hd, "
        f"{d.hex_md5('pf_kt')} as pf_kd "
        f"from (select {cols}, {d.row_text(plan.key)} as pf_kt, "
        f"{d.row_text(plan.hashed)} as pf_rt from {ref}) as pf_rows) as pf_hashed) as pf_weighted "
        f"group by pf_p"
    )


def partition_filter(d: Dialect, plan: Plan, partitions: Sequence[int]) -> str:
    """A WHERE clause selecting the given partitions, for the row-level drill-down."""
    values = ", ".join(str(int(p)) for p in partitions)
    if plan.partition is None:
        key_hash = d.hex_md5(d.row_text(plan.key))
        return f"mod({d.hex_slice(key_hash, 1)}, {plan.buckets}) in ({values})"
    return f"{_date_partition(d, plan)} in ({values})"


# --- self-test ----------------------------------------------------------------------------

# Fixed values that exercise the serialisation: multi-byte and combining characters, the
# separator characters inside a string, the epoch boundaries, a leap day, negative numbers,
# a decimal with trailing zero, and nulls of every family.
SELF_TEST_ROWS: tuple[tuple[Any, ...], ...] = (
    (1, "héllo", date(2026, 12, 14), datetime(2026, 12, 14, 10, 0), Decimal("12.50"), True),
    (
        -42,
        "e\u0301\U0001f44d |~:",
        date(1970, 1, 1),
        datetime(1970, 1, 1, 0, 0, 0, 1),
        Decimal("-0.01"),
        False,
    ),
    (0, "", date(1969, 12, 31), datetime(2000, 2, 29, 23, 59, 59), Decimal("0.00"), True),
    (None, None, None, None, None, None),
)
SELF_TEST_COLUMNS = (
    Column("b", "boolean"),
    Column("d", "date"),
    Column("i", "integer"),
    Column("m", "decimal", scale=2),
    Column("s", "string"),
    Column("t", "timestamp", has_tz=False),
)


def _literal(d: Dialect, value: Any, family: str) -> str:
    types = {
        "duckdb": {"integer": "bigint", "string": "varchar", "date": "date",
                   "timestamp": "timestamp", "decimal": "decimal(10, 2)", "boolean": "boolean"},
        "bigquery": {"integer": "int64", "string": "string", "date": "date",
                     "timestamp": "datetime", "decimal": "numeric", "boolean": "bool"},
        "snowflake": {"integer": "number(38, 0)", "string": "varchar", "date": "date",
                      "timestamp": "timestamp_ntz", "decimal": "number(10, 2)",
                      "boolean": "boolean"},
    }[d.kind]  # fmt: skip
    if value is None:
        return f"cast(null as {types[family]})"
    if family in ("integer", "boolean"):
        return str(value).lower()
    if family == "timestamp":
        return f"cast('{value.isoformat(sep=' ')}' as {types[family]})"
    return f"cast('{value}' as {types[family]})"


def self_test_sql(d: Dialect) -> str:
    order = ("i", "s", "d", "t", "m", "b")
    by_name = {c.name: c for c in SELF_TEST_COLUMNS}
    rows = " union all ".join(
        "select "
        + ", ".join(
            f"{_literal(d, v, by_name[n].family)} as {n}" for n, v in zip(order, row, strict=True)
        )
        for row in SELF_TEST_ROWS
    )
    rt = d.row_text(SELF_TEST_COLUMNS)
    return (
        f"select count(*) as n, sum({d.hex_slice('hd', 1)}) as h1, "
        f"sum({d.hex_slice('hd', 9)}) as h2 "
        f"from (select {d.hex_md5('rt')} as hd from (select {rt} as rt from ({rows}) as v_) as r_)"
        " as h_"
    )


def expected_self_test() -> tuple[int, int, int]:
    order = ("i", "s", "d", "t", "m", "b")
    h1 = h2 = 0
    for row in SELF_TEST_ROWS:
        values = dict(zip(order, row, strict=True))
        text = canonical_row(
            [canonical_text(values[c.name], c.family, c.scale) for c in SELF_TEST_COLUMNS]
        )
        a, b = digest_slices(text)
        h1, h2 = h1 + a, h2 + b
    return len(SELF_TEST_ROWS), h1, h2


def self_test_passes(result: pa.Table) -> tuple[bool, str]:
    row = {k.lower(): v[0] for k, v in result.to_pydict().items()}
    got = (int(row["n"]), int(row["h1"]), int(row["h2"]))
    want = expected_self_test()
    if got == want:
        return True, "canonical checksum matches the reference"
    return False, f"canonical checksum differs from the reference: {got} vs {want}"
