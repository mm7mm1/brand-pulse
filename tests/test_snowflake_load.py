"""The Snowflake loader against a recording fake: statement order, verification, rollback.
What Snowflake itself does with these statements is covered only by a live run."""

from datetime import UTC, date, datetime

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from pulse.config import Brand
from pulse.ingest import run
from pulse.lake import Lake
from pulse.snowflake_load import load, scan_lake
from pulse.synthetic import SyntheticClient

NIKE = Brand("nike", "Nike", "sportswear", "en.wikipedia", "Nike,_Inc.")
NOW = datetime(2026, 11, 10, 6, tzinfo=UTC)


class FakeCursor:
    def __init__(self, conn):
        self.conn, self.description, self._rows = conn, [("status",)], []

    def execute(self, sql):
        sql = " ".join(sql.split())
        self.conn.statements.append(sql)
        if sql.startswith("copy into"):
            self.description = [("file",), ("status",), ("rows_parsed",), ("rows_loaded",)]
            self._rows = [("f", "LOADED", n, n) for n in self.conn.copy_rows]
        elif sql.startswith("select count(*)"):
            self._rows = [self.conn.table_state]
        return self

    def fetchall(self):
        return self._rows

    def fetchone(self):
        return self._rows[0]


class FakeConnection:
    def __init__(self, copy_rows, table_state):
        self.statements, self.copy_rows, self.table_state = [], copy_rows, table_state

    def cursor(self):
        return FakeCursor(self)


@pytest.fixture
def lake(tmp_path):
    run(
        [NIKE],
        SyntheticClient(),
        Lake(str(tmp_path)),
        date(2026, 10, 30),
        date(2026, 11, 2),
        now=NOW,
    )
    return tmp_path


def test_scan_counts_rows_and_fingerprints_the_files(lake):
    snapshot = scan_lake(lake)
    assert len(snapshot.files) == 2 and snapshot.rows == 31 + 2
    assert snapshot.fingerprint == scan_lake(lake).fingerprint  # same files, same input


def test_load_replaces_bronze_in_one_transaction(lake):
    snapshot = scan_lake(lake)
    conn = FakeConnection(copy_rows=[31, 2], table_state=(snapshot.rows, snapshot.views))
    load(conn, lake)

    verbs = [s.split()[0] for s in conn.statements]
    assert verbs == [
        "create",
        "create",
        "remove",
        "put",
        "put",
        "begin",
        "delete",
        "copy",
        "select",
        "commit",
    ]
    puts = [s for s in conn.statements if s.startswith("put")]
    assert puts[0].startswith(f"put 'file://{lake.resolve()}/pageviews/month=2026-10/*.parquet'")
    assert "@bronze.lake/pageviews/2026-10/" in puts[0]
    copy = next(s for s in conn.statements if s.startswith("copy"))
    assert "match_by_column_name = case_insensitive" in copy and "force = true" in copy


def test_count_mismatch_rolls_back_and_raises(lake):
    snapshot = scan_lake(lake)
    conn = FakeConnection(copy_rows=[31], table_state=(31, snapshot.views))
    with pytest.raises(RuntimeError, match="rows copied: lake 33, snowflake 31"):
        load(conn, lake)
    assert conn.statements[-1] == "rollback" and "commit" not in conn.statements


def test_empty_lake_fails_before_touching_snowflake(tmp_path):
    conn = FakeConnection([], (0, 0))
    with pytest.raises(RuntimeError, match="nothing to load"):
        load(conn, tmp_path)
    assert conn.statements == []


def test_added_column_is_ignored_like_on_the_other_warehouses(lake, caplog):
    path = next((lake / "pageviews").glob("month=2026-11/*.parquet"))
    pq.write_table(pq.ParquetFile(path).read().append_column("extra", pa.array([1] * 2)), path)
    assert scan_lake(lake).rows == 33
    assert "columns the warehouses ignore: extra" in caplog.text


@pytest.mark.parametrize(
    "change, message",
    [
        (lambda t: t.drop_columns(["views"]), "missing views"),
        (
            lambda t: t.set_column(4, "views", t.column("views").cast(pa.string())),
            "views is string",
        ),
    ],
)
def test_missing_or_retyped_column_fails_before_touching_snowflake(lake, change, message):
    path = next((lake / "pageviews").glob("month=2026-11/*.parquet"))
    pq.write_table(change(pq.ParquetFile(path).read()), path)  # no hive month column
    conn = FakeConnection([], (0, 0))
    with pytest.raises(RuntimeError, match=message):
        load(conn, lake)
    assert conn.statements == []


def test_gcs_lake_is_refused():
    with pytest.raises(RuntimeError, match="reads a local lake"):
        scan_lake("gs://bucket/lake")
