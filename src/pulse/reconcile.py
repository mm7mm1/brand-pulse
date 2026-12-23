"""Cross-warehouse reconciliation: do two builds of the same lake agree, and if not, where?

Two modes, chosen per table (`auto` picks by row count):

full          Each table is pulled from both sides as Arrow, normalised to one type system
              (lower-case names, UTC microsecond timestamps, int64, exact decimals,
              float64) and compared row by row in an in-memory DuckDB. Cost grows with the
              table; nothing escapes it. `exact` also sets every tolerance to zero.
hierarchical  Each side computes a profile per partition in its own SQL (pulse.profile):
              counts, null counts, an order-independent checksum of the exact columns and
              float aggregates. Only partitions whose profiles differ are fetched and
              compared row by row, with the same checks as full mode.

Full mode runs these deterministic, key-ordered checks:

    schema       same columns, same type family
    row_count    same number of rows
    primary_key  no duplicate or null keys, on either side
    nulls        same null count per column
    aggregates   count, sum, min, max per measure, within tolerance
    dimensions   row count and measure sums per dimension value
    rows         full outer join on the key: missing rows and differing values

A failing check carries a sample of the offending keys and values, so a report says which
brand and day differ, not only that something does.
"""

from __future__ import annotations

import json
import time
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field, replace
from typing import Any

import pyarrow as pa
import pyarrow.compute as pc

from pulse import profile as pf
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
    # Columns whose values say when a side was built, not what it holds: their presence, type
    # and nulls are still checked, their values are not
    build_history: tuple[str, ...] = ()
    # Absolute tolerance per column, for values rounded in the model (lift to 0.01): two
    # engines can land on either side of a rounding boundary.
    abs_tolerance: Mapping[str, float] = field(default_factory=dict)
    rel_tolerance: float = 1e-9  # double-precision sums differ in summation order only
    # Hierarchical mode: profile per day (or month) of this date column; None buckets the
    # rows by a hash of their key instead
    partition: str | None = "view_date"
    grain: str = "day"
    buckets: int = 16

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
    TableSpec("config", "brands", key=("brand_id",), dimensions=("category",), partition=None),
    TableSpec(
        "gold",
        "fct_brand_daily",
        key=("brand_id", "view_date"),
        dimensions=("category", "brand_id"),
        measures=("views",),
        timestamps=("_loaded_at",),
        # Ingestion restamps the whole month, an incremental build copies only the last days:
        # a table built daily and a fresh one keep different stamps for the same views.
        # Staging, compared above, is where equal stamps prove identical input
        build_history=("_loaded_at",),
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
    mode: str = "full"
    rows_fetched: int = 0  # rows moved from the warehouses to this process, both sides
    notes: list[str] = field(default_factory=list)
    seconds: float = 0.0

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
            lines += [
                "",
                f"## {t.table}",
                "",
                f"Mode: {t.mode}, rows fetched: {t.rows_fetched}, {t.seconds:.2f} s.",
            ]
            lines += [f"Note: {n}" for n in t.notes]
            lines += ["", "| check | result | detail |", "|---|---|---|"]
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
                    {
                        "table": t.table,
                        "ok": t.ok,
                        "mode": t.mode,
                        "rows_fetched": t.rows_fetched,
                        "seconds": round(t.seconds, 3),
                        "notes": t.notes,
                        "checks": [vars(c) for c in t.checks],
                    }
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
        return "integer" if t.scale == 0 else "decimal"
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
    DuckDB BIGINT and DOUBLE. Integral decimals become int64; fractional decimals stay exact
    (two scales compare by value). Timestamps become UTC microseconds: a naive timestamp is
    taken as UTC, which is what the Snowflake query below converts TIMESTAMP_TZ to.
    """
    columns, names = [], []
    for name, column in zip(table.column_names, table.columns, strict=True):
        t = column.type
        if pa.types.is_decimal(t):
            # an integral NUMBER(38, 0) beyond int64 stays a decimal rather than overflow
            fits = t.scale == 0 and _fits_int64(column)
            t_new: pa.DataType = pa.int64() if fits else t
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


def _fits_int64(column: pa.ChunkedArray | pa.Array) -> bool:
    lo, hi = pc.min(column).as_py(), pc.max(column).as_py()
    return lo is None or (-(2**63) <= lo and hi < 2**63)


def _align_decimal_and_float(left: pa.Table, right: pa.Table) -> tuple[pa.Table, pa.Table]:
    """A column that is a decimal on one side and a double on the other compares as double."""

    def cast(table: pa.Table, other: pa.Table) -> pa.Table:
        for i, name in enumerate(table.column_names):
            if name in other.column_names and pa.types.is_decimal(table.schema.field(i).type):
                if pa.types.is_floating(other.schema.field(name).type):
                    table = table.set_column(i, name, table.column(i).cast(pa.float64()))
        return table

    return cast(left, right), cast(right, left)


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
    tol = spec.abs_tolerance.get(column, 0.0)
    # Only floats depend on summation order; an integer or a decimal is exact, and a relative
    # tolerance would hide a real difference once the values are large
    rel = spec.rel_tolerance if kind == "float" else 0.0
    if kind == "float" or tol:
        return (
            f"(({left} is null) != ({right} is null) or abs({left} - {right}) > "
            f"{tol} + {rel} * greatest(abs({left}), abs({right})))"
        )
    return f"{left} is distinct from {right}"


def compare(left: pa.Table, right: pa.Table, spec: TableSpec) -> list[Check]:
    import duckdb

    left, right = _align_decimal_and_float(normalize(left), normalize(right))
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
            if x is None or y is None:
                differs = True
            elif stat == "count" or lt[m] != "float":  # exact, like _differs
                differs = abs(x - y) > (0 if stat == "count" else tol_abs)
            else:
                differs = abs(x - y) > tol_abs + spec.rel_tolerance * max(abs(x), abs(y))
            if differs:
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
            + [_differs(spec, m, lt[m], f"a.{m}", f"b.{m}") for m in measures]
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
    for c in (c for c in common if c not in (*spec.key, *spec.build_history)):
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


@dataclass(frozen=True)
class Options:
    mode: str = "auto"  # auto, full or hierarchical
    exact: bool = False  # full mode with every tolerance at zero
    full_threshold_rows: int = 50_000  # auto: full comparison up to this many rows a side
    max_drill_partitions: int = 20  # hierarchical: partitions compared row by row, at most


def reconcile(
    left: Session,
    right: Session,
    specs: Iterable[TableSpec] = SPECS,
    left_name: str | None = None,
    right_name: str | None = None,
    options: Options | None = None,
) -> Report:
    options = options or Options()
    if options.mode not in ("auto", "full", "hierarchical"):
        raise ValueError(f"unknown reconciliation mode {options.mode!r}")
    self_tests: dict[int, tuple[bool, str]] = {}
    tables = []
    for spec in specs:
        started = time.perf_counter()
        tables.append(_one(left, right, spec, options, self_tests))
        tables[-1].seconds = time.perf_counter() - started
    return Report(left_name or left.kind, right_name or right.kind, tables)


def _one(
    left: Session,
    right: Session,
    spec: TableSpec,
    options: Options,
    self_tests: dict[int, tuple[bool, str]],
) -> TableReport:
    mode, notes = options.mode, []
    if spec.build_history:
        notes.append(
            f"values of {', '.join(spec.build_history)} not compared: they record when each "
            "side was built"
        )
    if options.exact:
        spec = replace(spec, abs_tolerance={}, rel_tolerance=0.0)
        return _full(left, right, spec, [*notes, "exact: every tolerance is zero"])
    if mode == "auto":
        n = max(_count(left, spec), _count(right, spec))
        mode = "full" if n <= options.full_threshold_rows else "hierarchical"
        notes.append(f"auto: {n} rows on the larger side, threshold {options.full_threshold_rows}")
    if mode == "hierarchical":
        for session in (left, right):
            if id(session) not in self_tests:
                self_tests[id(session)] = _self_test(session)
        failed = [
            f"{s.kind}: {self_tests[id(s)][1]}" for s in (left, right) if not self_tests[id(s)][0]
        ]
        if failed:
            notes.append("checksum self-test failed, compared in full - " + "; ".join(failed))
            mode = "full"
    if mode == "full":
        return _full(left, right, spec, notes)
    return _hierarchical(left, right, spec, options, notes)


def _count(session: Session, spec: TableSpec) -> int:
    table, _ = session.query(
        f"select count(*) as n from {session.table_ref(spec.schema, spec.table)}"
    )
    return int(table.column(0)[0].as_py())


def _self_test(session: Session) -> tuple[bool, str]:
    table, _ = session.query(pf.self_test_sql(pf.Dialect(session.kind)))
    return pf.self_test_passes(table)


def _full(left: Session, right: Session, spec: TableSpec, notes: list[str]) -> TableReport:
    lt, _ = left.query(select_sql(left, spec))
    rt, _ = right.query(select_sql(right, spec))
    return TableReport(spec.name, compare(lt, rt, spec), "full", lt.num_rows + rt.num_rows, notes)


# --- hierarchical -------------------------------------------------------------------------


def _probe(session: Session, spec: TableSpec) -> pa.Schema:
    table, _ = session.query(f"select * from {session.table_ref(spec.schema, spec.table)} limit 0")
    return pa.schema([f.with_name(f.name.lower()) for f in table.schema])


def _plans(spec: TableSpec, ls: pa.Schema, rs: pa.Schema) -> tuple[Check, pf.Plan, pf.Plan] | Check:
    lf = {f.name: family(f.type) for f in ls}
    rf = {f.name: family(f.type) for f in rs}
    only_l, only_r = sorted(lf.keys() - rf.keys()), sorted(rf.keys() - lf.keys())
    comparable = {"decimal", "float"}
    mistyped = sorted(
        c for c in lf.keys() & rf.keys() if lf[c] != rf[c] and {lf[c], rf[c]} != comparable
    )
    problems = []
    if only_l:
        problems.append(f"only left: {', '.join(only_l)}")
    if only_r:
        problems.append(f"only right: {', '.join(only_r)}")
    if mistyped:
        problems.append("type differs: " + ", ".join(f"{c} {lf[c]} vs {rf[c]}" for c in mistyped))
    schema = Check("schema", not problems, "; ".join(problems) or f"{len(lf)} columns")
    common = sorted(c for c in lf.keys() & rf.keys() if c not in mistyped)
    missing_key = [k for k in spec.key if k not in common]
    if missing_key or (spec.partition and spec.partition not in common):
        absent = missing_key or [str(spec.partition)]
        return Check(
            "schema", False, f"key or partition column missing: {', '.join(map(str, absent))}"
        )

    def plan(schema: pa.Schema) -> pf.Plan:
        columns = {}
        for c in common:
            fam = "float" if "float" in (lf[c], rf[c]) else lf[c]
            scale = max(
                (s.field(c).type.scale for s in (ls, rs) if pa.types.is_decimal(s.field(c).type)),
                default=0,
            )
            t = schema.field(c).type
            has_tz = not pa.types.is_timestamp(t) or t.tz is not None
            columns[c] = pf.Column(c, fam, scale if fam == "decimal" else 0, has_tz)
        compared = [col for col in columns.values() if col.name not in spec.build_history]
        return pf.Plan(
            key=tuple(columns[k] for k in spec.key),
            hashed=tuple(col for col in compared if col.family in pf.HASHED_FAMILIES),
            floats=tuple(col.name for col in compared if col.family == "float"),
            all_columns=tuple(common),
            partition=spec.partition,
            grain=spec.grain,
            buckets=spec.buckets,
        )

    return schema, plan(ls), plan(rs)


def _profiles(session: Session, spec: TableSpec, plan: pf.Plan) -> dict[int, dict[str, Any]]:
    sql = pf.profile_sql(pf.Dialect(session.kind), session.table_ref(spec.schema, spec.table), plan)
    table, _ = session.query(sql)
    return {int(r["partition_id"]): r for r in normalize(table).to_pylist()}


def _close(spec: TableSpec, column: str, a: Any, b: Any, scale: float = 1.0) -> bool:
    if a is None or b is None:
        return a is None and b is None
    tol = spec.abs_tolerance.get(column, 0.0) * scale
    return abs(float(a) - float(b)) <= tol + spec.rel_tolerance * max(abs(float(a)), abs(float(b)))


def _partition_reasons(
    spec: TableSpec, plan: pf.Plan, a: dict[str, Any] | None, b: dict[str, Any] | None
) -> list[str]:
    if a is None or b is None:
        return ["only right" if a is None else "only left"]
    reasons = []
    if a["n"] != b["n"]:
        reasons.append(f"rows {a['n']} vs {b['n']}")
    if a["n"] - a["n_keys"] != b["n"] - b["n_keys"]:
        reasons.append("duplicate keys")
    if a["null_keys"] != b["null_keys"]:
        reasons.append("null keys")
    if (a["h1"], a["h2"]) != (b["h1"], b["h2"]):
        reasons.append("checksum")
    reasons += [f"nulls in {c}" for c in plan.all_columns if a[f"nulls__{c}"] != b[f"nulls__{c}"]]
    for f in plan.floats:
        n = max(a[f"{f}__count"] or 0, 1)
        if (
            a[f"{f}__count"] != b[f"{f}__count"]
            or not _close(spec, f, a[f"{f}__sum"], b[f"{f}__sum"], n)
            or not _close(spec, f, a[f"{f}__min"], b[f"{f}__min"])
            or not _close(spec, f, a[f"{f}__max"], b[f"{f}__max"])
            or not _close(spec, f, a[f"{f}__wsum"], b[f"{f}__wsum"], max(a["w"], 1))
        ):
            reasons.append(f"aggregates of {f}")
    return reasons


def _hierarchical(
    left: Session, right: Session, spec: TableSpec, options: Options, notes: list[str]
) -> TableReport:
    planned = _plans(spec, _probe(left, spec), _probe(right, spec))
    if isinstance(planned, Check):
        return TableReport(spec.name, [planned], "hierarchical", 0, notes)
    schema, lplan, rplan = planned
    lp, rp = _profiles(left, spec, lplan), _profiles(right, spec, rplan)
    fetched = len(lp) + len(rp)
    checks = [schema]

    nl, nr = sum(r["n"] for r in lp.values()), sum(r["n"] for r in rp.values())
    checks.append(Check("row_count", nl == nr, f"left {nl}, right {nr}"))
    for name, prof in (("primary_key_left", lp), ("primary_key_right", rp)):
        dupes = sum(r["n"] - r["n_keys"] for r in prof.values())
        null_keys = sum(r["null_keys"] for r in prof.values())
        bad = [
            {"partition": lplan.partition_label(p), "duplicated_rows": r["n"] - r["n_keys"]}
            for p, r in sorted(prof.items())
            if r["n"] != r["n_keys"]
        ][:SAMPLE_ROWS]
        message = (
            f"{dupes} duplicated rows, {null_keys} null keys" if dupes or null_keys else "unique"
        )
        checks.append(Check(name, not dupes and not null_keys, message, bad))
    null_diffs = []
    for c in lplan.all_columns:
        a = sum(r[f"nulls__{c}"] for r in lp.values())
        b = sum(r[f"nulls__{c}"] for r in rp.values())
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

    mismatched = {}
    for p in sorted(lp.keys() | rp.keys()):
        reasons = _partition_reasons(spec, lplan, lp.get(p), rp.get(p))
        if reasons:
            mismatched[p] = reasons
    total = len(lp.keys() | rp.keys())
    checks.append(
        Check(
            "partitions",
            not mismatched,
            f"{len(mismatched)} of {total} differ" if mismatched else f"all {total} agree",
            [
                {"partition": lplan.partition_label(p), "reasons": "; ".join(r)}
                for p, r in list(mismatched.items())[:SAMPLE_ROWS]
            ],
        )
    )
    if not mismatched:
        for name in ("missing_rows", "values"):
            checks.append(Check(name, True, "no partition to compare: all profiles agree"))
        return TableReport(spec.name, checks, "hierarchical", fetched, notes)

    drilled = list(mismatched)[: options.max_drill_partitions]
    if len(drilled) < len(mismatched):
        notes.append(f"row-level comparison limited to the first {len(drilled)} partitions")
    lt, _ = left.query(
        select_sql(left, spec)
        + " where "
        + pf.partition_filter(pf.Dialect(left.kind), lplan, drilled)
    )
    rt, _ = right.query(
        select_sql(right, spec)
        + " where "
        + pf.partition_filter(pf.Dialect(right.kind), rplan, drilled)
    )
    fetched += lt.num_rows + rt.num_rows
    detail = {c.name: c for c in compare(lt, rt, spec)}
    for name in ("missing_rows", "values"):
        found = detail.get(name)
        if found is not None:
            message = f"{found.message} (in {len(drilled)} drilled partitions)"
            checks.append(Check(name, found.ok, message, found.sample))
    return TableReport(spec.name, checks, "hierarchical", fetched, notes)


def select_specs(names: Sequence[str] | None) -> list[TableSpec]:
    if not names:
        return list(SPECS)
    by_name = {s.name: s for s in SPECS} | {s.table: s for s in SPECS}
    unknown = [n for n in names if n not in by_name]
    if unknown:
        raise ValueError(f"unknown table(s): {', '.join(unknown)}; known: {sorted(by_name)}")
    return [by_name[n] for n in names]
