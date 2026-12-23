"""Load the local parquet lake into Snowflake: PUT to a stage, COPY INTO bronze.

DuckDB reads the lake in place and BigQuery through an external table; Snowflake gets a
copy, because an external stage would need a cloud bucket and a storage integration that a
local lake does not have. The copy is refreshed as a whole:

    outside any transaction           inside one transaction
    -----------------------           ----------------------
    check the lake and the table      BEGIN
    CREATE TEMPORARY STAGE (run's)    DELETE FROM bronze.pageviews
    PUT every month, check results    COPY INTO from the run's stage, check every file
    LIST the stage, check every file  check rows, sum of views, per month, against the lake
                                      COMMIT - or ROLLBACK on any failure
    DROP STAGE (also on failure)

Stage operations (CREATE STAGE, PUT, LIST, DROP) are not transactional: a failure there
leaves the table as it was, because the transaction has not begun. A failure from DELETE
to COMMIT rolls back, so bronze holds either the previous load or this one, never a mix.

Each run stages into its own TEMPORARY stage, named after the run. Another session cannot
see it, so two overlapping runs never read, overwrite or remove each other's files, and
Snowflake drops it with the session even if this process is killed before its own DROP.
Overlapping runs still both replace the table: Snowflake serialises their DELETEs on the
table lock, each transaction verifies its own load, and the last to commit wins - with
identical lakes, an identical table.

Reruns are safe: the table is replaced, not appended to, and FORCE = TRUE makes COPY load
the files again even though Snowflake's load metadata has seen files of that name before.
"""

from __future__ import annotations

import hashlib
import logging
import uuid
from collections import defaultdict
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from pulse.lake import PAGEVIEWS_SCHEMA

log = logging.getLogger(__name__)

SCHEMA = "bronze"
TABLE = f"{SCHEMA}.pageviews"
FILE_FORMAT = "type = parquet use_logical_type = true"
AES_BLOCK = 16  # bytes; the client pads every file it encrypts to a whole block

# Nullable on purpose: the dbt tests reject nulls on every warehouse alike, instead of
# Snowflake failing at load time while DuckDB and BigQuery fail in dbt.
TABLE_COLUMNS = {
    "brand_id": "TEXT",
    "wiki_project": "TEXT",
    "articles": "TEXT",
    "date": "DATE",
    "views": "NUMBER",
    "_loaded_at": "TIMESTAMP_TZ",
    "_run_id": "TEXT",
}
DDL = f"""create transient table if not exists {TABLE} (
    brand_id varchar,
    wiki_project varchar,
    articles varchar,
    date date,
    views number(38, 0),
    _loaded_at timestamp_tz,
    _run_id varchar
)
data_retention_time_in_days = 1
comment = 'Raw pageviews, one row per brand and day; reloaded whole from the lake'"""


@dataclass(frozen=True)
class LakeSnapshot:
    """The files to load and what Snowflake must hold once they are loaded."""

    root: Path
    files: tuple[Path, ...]
    rows: int
    views: int
    fingerprint: str  # sha256 over the slice names and bytes: identical input, provably
    by_month: dict[str, tuple[int, int]] = field(default_factory=dict)  # rows, views
    query_ids: tuple[str, ...] = ()  # the load's warehouse queries, for cost attribution

    @property
    def months(self) -> list[Path]:
        return sorted({f.parent for f in self.files})

    def local_sizes(self) -> dict[str, int]:
        """month/file -> bytes on disk. The stage may hold more: see `_upload_is_complete`."""
        return {
            f"{f.parent.name.removeprefix('month=')}/{f.name}": f.stat().st_size for f in self.files
        }


def scan_lake(lake_root: str | Path, dataset: str = "pageviews") -> LakeSnapshot:
    """Validate the lake before anything touches Snowflake."""
    root = Path(lake_root)
    if "://" in str(lake_root):
        raise RuntimeError("load-snowflake reads a local lake; copy gs:// slices locally first")
    files = tuple(sorted((root / dataset).glob("month=*/*.parquet")))
    if not files:
        raise RuntimeError(f"no parquet slices under {root / dataset} - nothing to load")

    digest, rows, views = hashlib.sha256(), 0, 0
    by_month: dict[str, list[int]] = defaultdict(lambda: [0, 0])
    for path in files:
        _check_schema(path, pq.read_schema(path))
        table = pq.ParquetFile(path).read(columns=["views"])
        n, v = table.num_rows, pc.sum(table.column("views")).as_py() or 0
        rows, views = rows + n, views + v
        month = by_month[path.parent.name.removeprefix("month=")]
        month[0], month[1] = month[0] + n, month[1] + v
        digest.update(str(path.relative_to(root)).encode())
        digest.update(path.read_bytes())
    return LakeSnapshot(
        root,
        files,
        rows,
        views,
        digest.hexdigest(),
        {m: (r, v) for m, (r, v) in sorted(by_month.items())},
    )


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


def _rows(cursor: Any) -> list[dict[str, Any]]:
    names = [d[0].lower() for d in cursor.description or ()]
    return [dict(zip(names, row, strict=True)) for row in cursor.fetchall()]


def check_table_schema(cursor: Any) -> None:
    """The target table predates this run: refuse to load into one that has drifted."""
    cursor.execute(
        "select lower(column_name) as column_name, data_type from information_schema.columns "
        f"where table_schema = '{SCHEMA.upper()}' and table_name = 'PAGEVIEWS'"
    )
    found = {r["column_name"]: r["data_type"] for r in _rows(cursor)}
    problems = [
        f"{c} {'missing' if c not in found else f'is {found[c]}, not {t}'}"
        for c, t in TABLE_COLUMNS.items()
        if found.get(c) != t
    ]
    if problems:
        raise RuntimeError(
            f"{TABLE} has drifted from the loader's schema ({'; '.join(problems)}): alter it, "
            "or drop it and let the next load create it"
        )
    extra = sorted(found.keys() - TABLE_COLUMNS.keys())
    if extra:
        log.warning("%s has columns the lake does not fill: %s", TABLE, ", ".join(extra))


def load(
    connection: Any,
    lake_root: str | Path,
    dataset: str = "pageviews",
    run_id: str | None = None,
    inject_failure_before_commit: bool = False,
) -> LakeSnapshot:
    """Replace bronze.pageviews with the lake. `inject_failure_before_commit` exists for the
    integration test of the rollback path on a real account; nothing else sets it."""
    snapshot = scan_lake(lake_root, dataset)
    run_id = run_id or uuid.uuid4().hex[:12]
    stage = f"{SCHEMA}.load_{run_id}"
    cur = connection.cursor()
    cur.execute(DDL)
    check_table_schema(cur)
    query_ids = [cur.sfqid]

    cur.execute(f"create temporary stage {stage} file_format = ({FILE_FORMAT})")
    try:
        _stage(cur, stage, dataset, snapshot)
        cur.execute("begin")
        try:
            cur.execute(f"delete from {TABLE}")
            query_ids.append(cur.sfqid)
            cur.execute(
                f"copy into {TABLE} from @{stage}/{dataset}/ "
                f"file_format = ({FILE_FORMAT}) match_by_column_name = case_insensitive "
                "pattern = '.*[.]parquet' force = true on_error = abort_statement"
            )
            query_ids.append(cur.sfqid)
            _check_copy(snapshot, _rows(cur))
            _check_table(cur, snapshot)
            query_ids.append(cur.sfqid)
            if inject_failure_before_commit:
                raise RuntimeError("injected failure before commit (integration test)")
            cur.execute("commit")
        except Exception:
            cur.execute("rollback")
            raise
    finally:
        try:
            cur.execute(f"drop stage if exists {stage}")
        except Exception:  # never mask the load's own error; the session drops it anyway
            log.warning("could not drop stage %s; it goes with the session", stage)
    log.info(
        "loaded %d rows from %d slices into %s (run %s, lake fingerprint %s)",
        snapshot.rows,
        len(snapshot.files),
        TABLE,
        run_id,
        snapshot.fingerprint[:12],
    )
    return replace(snapshot, query_ids=tuple(query_ids))


def _stage(cur: Any, stage: str, dataset: str, snapshot: LakeSnapshot) -> None:
    uploaded: dict[str, tuple[int, int]] = {}
    for month_dir in snapshot.months:
        # The local path holds `=` (month=2026-11), so the file URI is quoted
        local = _sql_literal(f"file://{month_dir.resolve().as_posix()}/*.parquet")
        month = month_dir.name.removeprefix("month=")
        cur.execute(
            f"put {local} @{stage}/{dataset}/{month}/ "
            "auto_compress = false overwrite = true parallel = 4"
        )
        rows = _rows(cur)
        failed = [r for r in rows if str(r.get("status", "")).upper() != "UPLOADED"]
        if failed:
            raise RuntimeError(f"PUT did not upload every file of {month_dir.name}: {failed[:3]}")
        for r in rows:
            uploaded[f"{month}/{r['target']}"] = (int(r["source_size"]), int(r["target_size"]))
    # PUT reports per call; LIST shows what the stage holds, so a file that went missing
    # or arrived truncated stops the load before the table is touched
    cur.execute(f"list @{stage}/{dataset}/")
    staged = {r["name"].split(f"/{dataset}/", 1)[-1]: int(r["size"]) for r in _rows(cur)}
    _check_stage(snapshot.local_sizes(), uploaded, staged)


def _check_stage(
    local: dict[str, int], uploaded: dict[str, tuple[int, int]], staged: dict[str, int]
) -> None:
    problems = []
    if missing := sorted(local.keys() - staged.keys()):
        problems.append(f"missing {missing[:5]}")
    if unexpected := sorted(staged.keys() - local.keys()):
        problems.append(f"unexpected {unexpected[:5]}")
    if unreported := sorted(local.keys() - uploaded.keys()):
        problems.append(f"not reported by PUT {unreported[:5]}")
    sizes = [
        f"{name} (local {local[name]}, PUT read {uploaded[name][0]} and sent "
        f"{uploaded[name][1]}, stage holds {staged[name]})"
        for name in sorted(local.keys() & uploaded.keys() & staged.keys())
        if not _upload_is_complete(local[name], *uploaded[name], staged[name])
    ]
    if sizes:
        problems.append(f"incomplete or changed: {', '.join(sizes[:5])}")
    if problems:
        raise RuntimeError("stage does not hold the lake: " + "; ".join(problems))


def _upload_is_complete(local: int, source: int, target: int, stored: int) -> bool:
    """Whether the stage holds all of a file, from its size on disk, PUT's source_size and
    target_size, and LIST's size.

    The stage legitimately holds more bytes than the disk: internal stages default to
    SNOWFLAKE_FULL, where the client encrypts each file before uploading it, and AES-CBC
    padding adds 1 to 16 bytes - a whole block to a file that already fills its last one.
    AUTO_COMPRESS = FALSE only turns gzip off. LIST reports the stored, encrypted size.
    """
    if source != local:  # the file changed after the lake was scanned
        return False
    if target > source:  # the client reports the bytes it sent: they must all be there
        return stored == target
    # Equal: either the stage is SNOWFLAKE_SSE and the client sent the file as it is, or an
    # older client reported the size before encrypting. Smaller: part of the file was sent.
    return target == source and stored in (source, source + AES_BLOCK - source % AES_BLOCK)


def _check_copy(snapshot: LakeSnapshot, results: list[dict[str, Any]]) -> None:
    # COPY that finds no file answers with a single `status` column instead of per-file rows
    loaded = [r for r in results if "file" in r]
    bad = [r for r in loaded if str(r.get("status", "")).upper() != "LOADED"]
    copied = sum(int(r.get("rows_loaded") or 0) for r in loaded)
    problems = []
    if len(loaded) != len(snapshot.files):
        problems.append(f"files copied: lake {len(snapshot.files)}, snowflake {len(loaded)}")
    if bad:
        problems.append(f"files not fully loaded: {[(r['file'], r['status']) for r in bad[:3]]}")
    if copied != snapshot.rows:
        problems.append(f"rows copied: lake {snapshot.rows}, snowflake {copied}")
    if problems:
        raise RuntimeError("COPY does not match the lake, rolled back: " + "; ".join(problems))


def _check_table(cur: Any, snapshot: LakeSnapshot) -> None:
    """Row count and sum of views, overall and per month: the business totals, inside the
    transaction, so what is verified is what commits."""
    cur.execute(
        f"select to_char(date, 'YYYY-MM') as month, count(*) as n, coalesce(sum(views), 0) as v "
        f"from {TABLE} group by 1"
    )
    found = {r["month"]: (int(r["n"]), int(r["v"])) for r in _rows(cur)}
    differ = {
        m: (snapshot.by_month.get(m), found.get(m))
        for m in sorted(snapshot.by_month.keys() | found.keys())
        if snapshot.by_month.get(m) != found.get(m)
    }
    rows = sum(n for n, _ in found.values())
    views = sum(v for _, v in found.values())
    problems = [
        f"{label}: lake {want}, snowflake {got}"
        for label, want, got in (
            ("rows in table", snapshot.rows, rows),
            ("sum of views", snapshot.views, views),
        )
        if want != got
    ]
    if differ:
        problems.append(
            "per month (rows, views) lake vs snowflake: "
            + ", ".join(f"{m} {a} vs {b}" for m, (a, b) in list(differ.items())[:5])
        )
    if problems:
        raise RuntimeError(
            "snowflake load does not match the lake, rolled back: " + "; ".join(problems)
        )
