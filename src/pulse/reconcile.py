"""Cross-warehouse reconciliation: do two builds of the same lake agree, and if not, where?

Each table is pulled from both sides as Arrow, normalised to one type system (lower-case
column names, UTC microsecond timestamps, int64, float64), and compared in an in-memory
DuckDB with deterministic, key-ordered checks:

    schema       same columns, same type family
    row_count    same number of rows
    primary_key  no duplicate or null keys, on either side
    nulls        same null count per column
    aggregates   count, sum, min, max per measure, within tolerance
    dimensions   row count and measure sums per dimension value
    rows         full outer join on the key: missing rows and differing values

A failing check carries a sample of the offending keys and values, so a report says which
brand and day differ, not only that something does. The pulled tables are small marts; a
mart of tens of millions of rows would need the aggregates pushed down into each warehouse.
"""

from __future__ import annotations

import json
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

import pyarrow as pa
import pyarrow.compute as pc

from pulse.warehouses import Session

SAMPLE_ROWS = 10


@dataclass(frozen=True)
class TableSpec:
    schema: str
    table: str
    key: tuple[str, ...]
    dimensions: tuple[str, ...] = ()
    measures: tuple[str, ...] = ()
    timestamps: tuple[str, ...] = ()
    # Absolute tolerance per column, for values rounded in the model (lift to 0.01): two
    # engines can land on either side of a rounding boundary.
    abs_tolerance: Mapping[str, float] = field(default_factory=dict)
    rel_tolerance: float = 1e-9  # double-precision sums differ in summation order only

    @property
    def name(self) -> str:
        return f"{self.schema}.{self.table}"


# The input snapshot first: if staging differs, the gold differences below it are expected
SPECS: tuple[TableSpec, ...] = (
    TableSpec(
        "silver",
        "stg_wiki__pageviews",
        key=("brand_id", "view_date"),
        dimensions=("brand_id",),
        measures=("views",),
        timestamps=("_loaded_at",),
    ),
    TableSpec("config", "brands", key=("brand_id",), dimensions=("category",)),
    TableSpec(
        "gold",
        "fct_brand_daily",
        key=("brand_id", "view_date"),
        dimensions=("category", "brand_id"),
        measures=("views",),
        timestamps=("_loaded_at",),
    ),
    TableSpec(
        "gold",
        "fct_share_of_attention",
        key=("brand_id", "view_date"),
        dimensions=("category",),
        measures=(
            "views",
            "share_of_attention",
            "share_7d_avg",
            "views_7d_avg",
            "views_wow_change",
        ),
        timestamps=("_loaded_at",),
    ),
    TableSpec(
        "gold",
        "fct_buzz_events",
        key=("brand_id", "view_date"),
        dimensions=("category",),
        measures=("views", "baseline_views", "lift", "z_score"),
        abs_tolerance={"baseline_views": 1.0, "lift": 0.01, "z_score": 0.01},
    ),
)


@dataclass
class Check:
    name: str
    ok: bool
    message: str
    sample: list[dict[str, Any]] = field(default_factory=list)


@dataclass
class TableReport:
    table: str
    checks: list[Check]

    @property
    def ok(self) -> bool:
        return all(c.ok for c in self.checks)


@dataclass
class Report:
    left: str
    right: str
    tables: list[TableReport]

    @property
    def ok(self) -> bool:
        return all(t.ok for t in self.tables)

    def failures(self) -> list[str]:
        return [f"{t.table}.{c.name}" for t in self.tables for c in t.checks if not c.ok]

    def to_markdown(self) -> str:
        lines = [f"# Reconciliation: {self.left} vs {self.right}", ""]
        lines.append(f"Result: **{'PASS' if self.ok else 'FAIL'}**")
        for t in self.tables:
            lines += ["", f"## {t.table}", "", "| check | result | detail |", "|---|---|---|"]
            for c in t.checks:
                lines.append(f"| {c.name} | {'pass' if c.ok else 'FAIL'} | {c.message} |")
            for c in t.checks:
                if c.sample:
                    lines += ["", f"`{c.name}` sample ({len(c.sample)} rows, key order):", ""]
                    lines += [f"- {json.dumps(row, default=str)}" for row in c.sample]
        return "\n".join(lines) + "\n"

    def to_json(self) -> str:
        return json.dumps(
            {
                "left": self.left,
                "right": self.right,
                "ok": self.ok,
                "tables": [
                    {"table": t.table, "ok": t.ok, "checks": [vars(c) for c in t.checks]}
                    for t in self.tables
                ],
            },
            default=str,
            indent=2,
        )


# --- normalisation ----------------------------------------------------------------------


def family(t: pa.DataType) -> str:
    if pa.types.is_integer(t):
        return "integer"
    if pa.types.is_floating(t):
        return "float"
    if pa.types.is_decimal(t):
        return "decimal"
    if pa.types.is_string(t) or pa.types.is_large_string(t):
        return "string"
    if pa.types.is_date(t):
        return "date"
    if pa.types.is_timestamp(t):
        return "timestamp"
    if pa.types.is_boolean(t):
        return "boolean"
    return str(t)


def normalize(table: pa.Table) -> pa.Table:
    """One type system for all three engines.

    Snowflake returns upper-case names and NUMBER as decimal; BigQuery INT64 and FLOAT64;
    DuckDB BIGINT and DOUBLE. Timestamps become UTC microseconds: a naive timestamp is taken
    as UTC, which is what the Snowflake query below converts TIMESTAMP_TZ to.
    """
    columns, names = [], []
    for name, column in zip(table.column_names, table.columns, strict=True):
        t = column.type
        if pa.types.is_decimal(t):
            t_new: pa.DataType = pa.int64() if t.scale == 0 else pa.float64()
        elif pa.types.is_integer(t):
            t_new = pa.int64()
        elif pa.types.is_floating(t):
            t_new = pa.float64()
        elif pa.types.is_large_string(t):
            t_new = pa.string()
        elif pa.types.is_date(t):
            t_new = pa.date32()
        elif pa.types.is_timestamp(t):
            if t.tz is None:
                column = pc.assume_timezone(column, "UTC")
            t_new = pa.timestamp("us", tz="UTC")
        else:
            t_new = t
        columns.append(column.cast(t_new) if column.type != t_new else column)
        names.append(name.lower())
    return pa.Table.from_arrays(columns, names=names)


def select_sql(session: Session, spec: TableSpec) -> str:
    ref = session.table_ref(spec.schema, spec.table)
    if session.kind == "snowflake" and spec.timestamps:
        # TIMESTAMP_TZ keeps a per-row offset that Arrow cannot carry: convert it to a UTC
        # wall clock in SQL, and normalize() reads that naive value back as UTC
        replaced = ", ".join(
            f"convert_timezone('UTC', {c})::timestamp_ntz as {c}" for c in spec.timestamps
        )
        return f"select * replace ({replaced}) from {ref}"
    return f"select * from {ref}"


# --- comparison -------------------------------------------------------------------------


def _rows(con: Any, sql: str) -> list[dict[str, Any]]:
    cur = con.execute(sql)
    names = [d[0] for d in cur.description]
    return [dict(zip(names, row, strict=True)) for row in cur.fetchall()]


def _differs(spec: TableSpec, column: str, kind: str, left: str, right: str) -> str:
    if kind in ("float", "integer") and column not in spec.key:
        tol = spec.abs_tolerance.get(column, 0.0)
        return (
            f"(({left} is null) != ({right} is null) or abs({left} - {right}) > "
            f"{tol} + {spec.rel_tolerance} * greatest(abs({left}), abs({right})))"
        )
    return f"{left} is distinct from {right}"


def compare(left: pa.Table, right: pa.Table, spec: TableSpec) -> list[Check]:
    import duckdb

    left, right = normalize(left), normalize(right)
    con = duckdb.connect()
    con.execute("set TimeZone = 'UTC'")
    con.register("l", left)
    con.register("r", right)
    checks: list[Check] = []

    # schema
    lt = {n: family(t) for n, t in zip(left.column_names, left.schema.types, strict=True)}
    rt = {n: family(t) for n, t in zip(right.column_names, right.schema.types, strict=True)}
    only_l, only_r = sorted(lt.keys() - rt.keys()), sorted(rt.keys() - lt.keys())
    mistyped = sorted(c for c in lt.keys() & rt.keys() if lt[c] != rt[c])
    problems = []
    if only_l:
        problems.append(f"only left: {', '.join(only_l)}")
    if only_r:
        problems.append(f"only right: {', '.join(only_r)}")
    if mistyped:
        problems.append("type differs: " + ", ".join(f"{c} {lt[c]} vs {rt[c]}" for c in mistyped))
    checks.append(Check("schema", not problems, "; ".join(problems) or f"{len(lt)} columns"))
    common = [c for c in left.column_names if c in rt and lt[c] == rt[c]]
    missing_key = [k for k in spec.key if k not in common]
    if missing_key:
        checks.append(Check("rows", False, f"key column missing: {', '.join(missing_key)}"))
        return checks

    # row counts
    nl, nr = left.num_rows, right.num_rows
    checks.append(Check("row_count", nl == nr, f"left {nl}, right {nr}"))

    # primary key: duplicates and nulls on each side
    key = ", ".join(spec.key)
    for side in ("l", "r"):
        dupes = _rows(
            con,
            f"select {key}, count(*) as n from {side} group by {key} having count(*) > 1 "
            f"order by {key} limit {SAMPLE_ROWS}",
        )
        null_keys = con.execute(
            f"select count(*) from {side} where " + " or ".join(f"{k} is null" for k in spec.key)
        ).fetchone()
        n_null = null_keys[0] if null_keys else 0
        name = "primary_key_" + ("left" if side == "l" else "right")
        message = (
            f"{len(dupes)}+ duplicated keys, {n_null} null keys" if dupes or n_null else "unique"
        )
        checks.append(Check(name, not dupes and not n_null, message, dupes))

    # null distribution
    null_diffs = []
    for c in common:
        (a,) = con.execute(f"select count(*) - count({c}) from l").fetchone() or (0,)
        (b,) = con.execute(f"select count(*) - count({c}) from r").fetchone() or (0,)
        if a != b:
            null_diffs.append({"column": c, "left_nulls": a, "right_nulls": b})
    checks.append(
        Check(
            "nulls",
            not null_diffs,
            f"{len(null_diffs)} columns differ" if null_diffs else "same null counts",
            null_diffs,
        )
    )

    measures = [m for m in spec.measures if m in common]

    # aggregates
    agg_diffs = []
    for m in measures:
        tol_abs = spec.abs_tolerance.get(m, 0.0) * max(nl, nr, 1)
        a = con.execute(f"select count({m}), sum({m}), min({m}), max({m}) from l").fetchone()
        b = con.execute(f"select count({m}), sum({m}), min({m}), max({m}) from r").fetchone()
        for stat, x, y in zip(("count", "sum", "min", "max"), a or (), b or (), strict=True):
            if x is None and y is None:
                continue
            if (
                x is None
                or y is None
                or abs(float(x) - float(y))
                > tol_abs + spec.rel_tolerance * max(abs(float(x)), abs(float(y)))
            ):
                agg_diffs.append({"measure": m, "stat": stat, "left": x, "right": y})
    checks.append(
        Check(
            "aggregates",
            not agg_diffs,
            f"{len(agg_diffs)} differ" if agg_diffs else f"{len(measures)} measures agree",
            agg_diffs,
        )
    )

    # dimensions: per-value row counts and measure sums
    dim_diffs: list[dict[str, Any]] = []
    for d in (d for d in spec.dimensions if d in common):
        sums = "".join(f", sum({m}) as {m}" for m in measures)
        cond = " or ".join(
            [_differs(spec, "n", "integer", "a.n", "b.n")]
            + [_differs(spec, m, "float", f"a.{m}", f"b.{m}") for m in measures]
        )
        rows = _rows(
            con,
            f"with a as (select {d}, count(*) as n{sums} from l group by {d}), "
            f"b as (select {d}, count(*) as n{sums} from r group by {d}) "
            f"select coalesce(a.{d}, b.{d}) as {d}, a.n as left_rows, b.n as right_rows"
            + "".join(f", a.{m} as left_{m}, b.{m} as right_{m}" for m in measures)
            + f" from a full outer join b on a.{d} = b.{d} where {cond} "
            f"order by 1 limit {SAMPLE_ROWS}",
        )
        dim_diffs += [{"dimension": d, **row} for row in rows]
    checks.append(
        Check(
            "dimensions",
            not dim_diffs,
            f"{len(dim_diffs)} dimension values differ" if dim_diffs else "all values agree",
            dim_diffs,
        )
    )

    # row level: missing rows, then value differences column by column
    join = " and ".join(f"l.{k} = r.{k}" for k in spec.key)
    keys_l = ", ".join(f"l.{k}" for k in spec.key)
    keys_r = ", ".join(f"r.{k}" for k in spec.key)
    (only_left,) = con.execute(f"select count(*) from l anti join r on {join}").fetchone() or (0,)
    (only_right,) = con.execute(f"select count(*) from r anti join l on {join}").fetchone() or (0,)
    order = ", ".join(str(i + 2) for i in range(len(spec.key)))
    missing = _rows(
        con,
        f"select 'left only' as side, {keys_l} from l anti join r on {join} "
        f"union all select 'right only', {keys_r} from r anti join l on {join} "
        f"order by {order} limit {SAMPLE_ROWS}",
    )
    checks.append(
        Check(
            "missing_rows",
            not (only_left or only_right),
            f"{only_left} only left, {only_right} only right",
            missing,
        )
    )

    value_diffs: list[dict[str, Any]] = []
    differing_columns = []
    for c in (c for c in common if c not in spec.key):
        cond = _differs(spec, c, lt[c], f"l.{c}", f"r.{c}")
        (n,) = con.execute(f"select count(*) from l join r on {join} where {cond}").fetchone() or (
            0,
        )
        if n:
            differing_columns.append(f"{c} ({n})")
            value_diffs += _rows(
                con,
                f"select '{c}' as column_name, {keys_l}, l.{c} as left_value, r.{c} as right_value "
                f"from l join r on {join} where {cond} order by {keys_l} limit {SAMPLE_ROWS}",
            )
    checks.append(
        Check(
            "values",
            not differing_columns,
            "differ: " + ", ".join(differing_columns) if differing_columns else "all values match",
            value_diffs,
        )
    )
    con.close()
    return checks


def reconcile(
    left: Session,
    right: Session,
    specs: Iterable[TableSpec] = SPECS,
    left_name: str | None = None,
    right_name: str | None = None,
) -> Report:
    tables = []
    for spec in specs:
        lt, _ = left.query(select_sql(left, spec))
        rt, _ = right.query(select_sql(right, spec))
        tables.append(TableReport(spec.name, compare(lt, rt, spec)))
    return Report(left_name or left.kind, right_name or right.kind, tables)


def select_specs(names: Sequence[str] | None) -> list[TableSpec]:
    if not names:
        return list(SPECS)
    by_name = {s.name: s for s in SPECS} | {s.table: s for s in SPECS}
    unknown = [n for n in names if n not in by_name]
    if unknown:
        raise ValueError(f"unknown table(s): {', '.join(unknown)}; known: {sorted(by_name)}")
    return [by_name[n] for n in names]
