"""Load the local parquet lake into Snowflake: PUT to an internal stage, COPY INTO bronze.

DuckDB reads the lake in place and BigQuery through an external table; Snowflake gets a
copy, because an external stage would need a cloud bucket and a storage integration that a
local lake does not have. The copy is refreshed as a whole, inside one transaction:

    remove stage -> PUT every slice -> BEGIN -> DELETE -> COPY INTO -> verify -> COMMIT

The lake is a few thousand rows, so a full reload is cheaper to reason about than tracking
which slices changed, and every warehouse sees exactly the files the lake holds. Any
failure - a drifted file schema, a COPY error, a row count that does not match the lake -
rolls back, and bronze keeps its previous contents.
"""

from __future__ import annotations

import hashlib
import logging
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from pulse.lake import PAGEVIEWS_SCHEMA

log = logging.getLogger(__name__)

STAGE = "bronze.lake"
TABLE = "bronze.pageviews"
FILE_FORMAT = "type = parquet use_logical_type = true"

# Nullable on purpose: the dbt tests reject nulls on every warehouse alike, instead of
# Snowflake failing at load time while DuckDB and BigQuery fail in dbt.
DDL = (
    f"create stage if not exists {STAGE} file_format = ({FILE_FORMAT})"
    " comment = 'Copy of the brand-pulse parquet lake, refreshed by pulse load-snowflake'",
    f"""create transient table if not exists {TABLE} (
        brand_id varchar,
        wiki_project varchar,
        articles varchar,
        date date,
        views number(38, 0),
        _loaded_at timestamp_tz,
        _run_id varchar
    )
    data_retention_time_in_days = 1
    comment = 'Raw pageviews, one row per brand and day; reloaded whole from the lake'""",
)


@dataclass(frozen=True)
class LakeSnapshot:
    """The files to load and what Snowflake must hold once they are loaded."""

    files: tuple[Path, ...]
    rows: int
    views: int
    fingerprint: str  # sha256 over the slice names and bytes: identical input, provably

    @property
    def months(self) -> list[Path]:
        return sorted({f.parent for f in self.files})


def scan_lake(lake_root: str | Path, dataset: str = "pageviews") -> LakeSnapshot:
    """Validate the lake before anything touches Snowflake."""
    root = Path(lake_root)
    if "://" in str(lake_root):
        raise RuntimeError("load-snowflake reads a local lake; copy gs:// slices locally first")
    files = tuple(sorted((root / dataset).glob("month=*/*.parquet")))
    if not files:
        raise RuntimeError(f"no parquet slices under {root / dataset} - nothing to load")

    digest, rows, views = hashlib.sha256(), 0, 0
    for path in files:
        _check_schema(path, pq.read_schema(path))
        table = pq.read_table(path, columns=["views"])
        rows += table.num_rows
        views += pc.sum(table.column("views")).as_py() or 0
        digest.update(str(path.relative_to(root)).encode())
        digest.update(path.read_bytes())
    return LakeSnapshot(files, rows, views, digest.hexdigest())


def _check_schema(path: Path, schema: pa.Schema) -> None:
    """Same contract as the other warehouses: an added column is ignored (DuckDB matches
    parquet columns by name, BigQuery's external table has an explicit schema, and COPY
    matches by name too); a missing or retyped column fails before anything is loaded."""
    problems = []
    for expected in PAGEVIEWS_SCHEMA:
        idx = schema.get_field_index(expected.name)
        if idx < 0:
            problems.append(f"missing {expected.name}")
        elif not schema.field(idx).type.equals(expected.type):
            problems.append(f"{expected.name} is {schema.field(idx).type}, not {expected.type}")
    if problems:
        raise RuntimeError(
            f"{path} does not match the lake schema ({'; '.join(problems)}): a schema change "
            "needs PAGEVIEWS_SCHEMA, the Snowflake DDL and the BigQuery external table together"
        )
    extra = [n for n in schema.names if n not in PAGEVIEWS_SCHEMA.names]
    if extra:
        log.warning("%s has columns the warehouses ignore: %s", path, ", ".join(extra))


def _sql_literal(value: str) -> str:
    return "'" + value.replace("\\", "\\\\").replace("'", "\\'") + "'"


def _fetch_column(cursor: Any, column: str) -> list[Any]:
    # COPY that finds no file answers with a single `status` column instead of per-file rows
    names = [d[0].lower() for d in cursor.description]
    if column not in names:
        return []
    index = names.index(column)
    return [row[index] for row in cursor.fetchall()]


def load(connection: Any, lake_root: str | Path, dataset: str = "pageviews") -> LakeSnapshot:
    snapshot = scan_lake(lake_root, dataset)
    cur = connection.cursor()
    for statement in DDL:
        cur.execute(statement)

    # Stage operations are not transactional: if a PUT fails, the table still holds the
    # previous load and the next run starts again from an emptied stage.
    stage_root = f"@{STAGE}/{dataset}/"
    cur.execute(f"remove {stage_root}")
    for month_dir in snapshot.months:
        # The local path holds `=` (month=2026-11), so the file URI is quoted
        local = _sql_literal(f"file://{month_dir.resolve().as_posix()}/*.parquet")
        target = f"{stage_root}{month_dir.name.removeprefix('month=')}/"
        cur.execute(f"put {local} {target} auto_compress = false overwrite = true parallel = 4")

    cur.execute("begin")
    try:
        cur.execute(f"delete from {TABLE}")
        cur.execute(
            f"copy into {TABLE} from {stage_root} "
            f"file_format = ({FILE_FORMAT}) match_by_column_name = case_insensitive "
            "pattern = '.*[.]parquet' force = true on_error = abort_statement"
        )
        loaded = sum(int(n) for n in _fetch_column(cur, "rows_loaded"))
        cur.execute(f"select count(*), coalesce(sum(views), 0) from {TABLE}")
        count, total = cur.fetchone()
        _check(snapshot, loaded, int(count), int(total))
        cur.execute("commit")
    except Exception:
        cur.execute("rollback")
        raise
    log.info(
        "loaded %d rows from %d slices into %s (lake fingerprint %s)",
        snapshot.rows,
        len(snapshot.files),
        TABLE,
        snapshot.fingerprint[:12],
    )
    return snapshot


def _check(snapshot: LakeSnapshot, loaded: int, count: int, total: int) -> None:
    problems: Sequence[str] = [
        f"{label}: lake {want}, snowflake {got}"
        for label, want, got in (
            ("rows copied", snapshot.rows, loaded),
            ("rows in table", snapshot.rows, count),
            ("sum of views", snapshot.views, total),
        )
        if want != got
    ]
    if problems:
        raise RuntimeError(
            "snowflake load does not match the lake, rolled back: " + "; ".join(problems)
        )
