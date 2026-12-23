"""The Snowflake loader against a simulated account: transaction boundaries, stage isolation,
verification and failure modes.

The simulation models what the loader relies on - temporary stages visible only to their
own session, PUT/LIST/COPY result rows, DELETE and COPY undone by ROLLBACK - not Snowflake
itself. Whether Snowflake behaves so is checked only by the integration workflow.

Stored sizes follow client-side encryption, the default of internal stages. Two things keep
that part honest: the connector's own PUT code runs offline against a local directory, and
the sizes Snowflake's tutorial shows for PUT and LIST are a test case.
"""

import base64
import copy
import os
import re
from datetime import UTC, date, datetime
from pathlib import Path
from types import SimpleNamespace

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import pytest

from pulse.config import Brand
from pulse.ingest import run
from pulse.lake import Lake
from pulse.snowflake_load import TABLE_COLUMNS, _upload_is_complete, load, scan_lake
from pulse.synthetic import SyntheticClient

NIKE = Brand("nike", "Nike", "sportswear", "en.wikipedia", "Nike,_Inc.")
PUMA = Brand("puma", "Puma", "sportswear", "en.wikipedia", "Puma_(brand)")
NOW = datetime(2026, 11, 3, 6, tzinfo=UTC)
PUT_COLUMNS = ["source", "target", "source_size", "target_size", "source_compression",
               "target_compression", "status", "message"]  # fmt: skip


def encrypted_size(n):
    """PKCS padding to 16-byte AES blocks: a file that fills its last block gets one more."""
    return (n // 16 + 1) * 16


class Account:
    """State shared by every session: the table, and which statements fail."""

    def __init__(self):
        self.table = None  # month -> [rows, views]; None until created
        self.columns = {}

    def session(self, **faults):
        return Session(self, faults)


class Session:
    """`encryption` is the stage's type. `client` is what PUT reports as target_size: the
    bytes it "sent" (connector 4.x) or the size "before_encryption" (older clients)."""

    def __init__(self, account, faults):
        self.account, self.faults = account, faults
        self.encryption = faults.pop("encryption", "SNOWFLAKE_FULL")
        self.client = faults.pop("client", "sent")
        self.stages = {}  # temporary stages live and die with the session
        self.statements, self.snapshot = [], None

    def cursor(self):
        return Cursor(self)

    def put(self, local):
        """PUT's result rows, and the size of each file as stored."""
        rows, stored = [], {}
        for path in sorted(Path(local).glob("*.parquet")):
            size = path.stat().st_size
            stored[path.name] = encrypted_size(size) if self.encryption.endswith("FULL") else size
            sent = stored[path.name] if self.client == "sent" else size
            status = self.faults.get("put_status", "UPLOADED")
            rows.append((path.name, path.name, size, sent, "PARQUET", "PARQUET", status, ""))
        return rows, stored


class ConnectorSession(Session):
    """PUT is the connector's real transfer agent, storing into a local directory."""

    def put(self, local):
        _, rows, stored = connector_put(Path(local), self.encryption)
        return rows, stored


def connector_put(local, encryption):
    agent_module = pytest.importorskip("snowflake.connector.file_transfer_agent")
    stage = local.parent.parent / "stored" / local.name
    data = {
        "command": "UPLOAD",
        "src_locations": [f"{local}/*.parquet"],
        "autoCompress": False,
        "sourceCompression": "auto_detect",
        "stageInfo": {"locationType": "LOCAL_FS", "location": str(stage), "creds": {}},
    }
    if encryption == "SNOWFLAKE_FULL":  # the server sends key material only for this type
        key = base64.b64encode(os.urandom(16)).decode()
        data["encryptionMaterial"] = {"queryStageMasterKey": key, "queryId": "q", "smkId": 1}
    connection = SimpleNamespace(converter_class=None)
    cursor = SimpleNamespace(connection=connection, _connection=connection)
    agent = agent_module.SnowflakeFileTransferAgent(cursor, "put", {"data": data})
    agent.execute()
    result = agent.result()
    columns = [c["name"] for c in result["rowtype"]]
    return columns, result["rowset"], {f.name: f.stat().st_size for f in stage.iterdir()}


class Cursor:
    def __init__(self, session):
        self.s, self.a = session, session.account
        self.description, self._rows, self.sfqid = [("status",)], [], None

    def _result(self, names, rows):
        self.description, self._rows = [(n,) for n in names], rows

    def execute(self, sql):
        sql = " ".join(sql.split())
        s, a, f = self.s, self.a, self.s.faults
        s.statements.append(sql)
        self.sfqid = f"query-{len(s.statements)}"
        if "before" in f and sql.startswith(f["before"]):
            f.pop("before_hook")()
            f.pop("before")
        for prefix in f.get("fail_on", ()):
            if sql.startswith(prefix):
                raise RuntimeError(f"simulated failure: {prefix}")
        if sql.startswith("create transient table if not exists"):
            if a.table is None:
                a.table, a.columns = {}, dict(TABLE_COLUMNS)
        elif "information_schema.columns" in sql:
            self._result(["COLUMN_NAME", "DATA_TYPE"], list(a.columns.items()))
        elif sql.startswith("create temporary stage"):
            s.stages[sql.split()[3]] = {}
        elif sql.startswith("put "):
            local, stage, month = re.match(
                r"put 'file://(.+)/\*\.parquet' @(\S+?)/pageviews/(\S+)/", sql
            ).groups()
            rows, stored = s.put(local)
            for name, size in stored.items():
                size += f.get("stored_off_by", {}).get(name, 0)
                s.stages[stage][f"pageviews/{month}/{name}"] = (Path(local) / name, size)
            self._result(PUT_COLUMNS, [r for r in rows if r[0] != f.get("unreported")])
        elif sql.startswith("list @"):
            stage = sql.split("@")[1].split("/")[0]
            self._result(
                ["name", "size", "md5", "last_modified"],
                [
                    (f"{stage.split('.')[-1]}/{name}", size, "x", "now")
                    for name, (_, size) in s.stages[stage].items()
                    if not name.endswith(f.get("lose", "\0"))
                ],
            )
        elif sql == "begin":
            s.snapshot = copy.deepcopy(a.table)
        elif sql.startswith("delete from bronze.pageviews"):
            a.table = {}
        elif sql.startswith("copy into"):
            stage = sql.split("@")[1].split("/")[0]
            if stage not in s.stages:
                raise RuntimeError(f"Stage '{stage}' does not exist or not authorized")
            rows = []
            for name, (path, _) in s.stages[stage].items():
                t = pq.ParquetFile(path).read(columns=["views"])
                month = a.table.setdefault(name.split("/")[1], [0, 0])
                month[0] += t.num_rows
                month[1] += pc.sum(t.column("views")).as_py()
                rows.append((name, f.get("copy_status", "LOADED"), t.num_rows, t.num_rows))
            self._result(["file", "status", "rows_parsed", "rows_loaded"], rows)
        elif sql.startswith("select to_char(date"):
            tamper = f.get("tamper", 0)
            self._result(
                ["MONTH", "N", "V"], [(m, n, v + tamper) for m, (n, v) in sorted(a.table.items())]
            )
        elif sql == "commit":
            s.snapshot = None
        elif sql == "rollback":
            a.table, s.snapshot = s.snapshot, None
        elif sql.startswith("drop stage if exists"):
            s.stages.pop(sql.split()[4], None)
        return self

    def fetchall(self):
        return self._rows


@pytest.fixture
def lake(tmp_path):
    run(
        [NIKE, PUMA],
        SyntheticClient(),
        Lake(str(tmp_path)),
        date(2026, 10, 30),
        date(2026, 11, 2),
        now=NOW,
    )
    return tmp_path


def holds_lake(account, lake):
    return account.table == {m: [r, v] for m, (r, v) in scan_lake(lake).by_month.items()}


def test_scan_counts_rows_per_month_and_fingerprints_the_files(lake):
    snapshot = scan_lake(lake)
    assert len(snapshot.files) == 4 and snapshot.rows == 2 * (31 + 2)
    assert list(snapshot.by_month) == ["2026-10", "2026-11"]
    assert snapshot.fingerprint == scan_lake(lake).fingerprint  # same files, same input


def test_stage_work_happens_before_the_transaction_and_the_stage_is_dropped(lake):
    account = Account()
    session = account.session()
    loaded = load(session, lake, run_id="r1")
    order = [sql.split()[0] for sql in session.statements]
    assert order == ["create", "select", "create", "put", "put", "list", "begin", "delete",
                     "copy", "select", "commit", "drop"]  # fmt: skip
    assert "create temporary stage bronze.load_r1" in session.statements[2]
    assert "from @bronze.load_r1/pageviews/" in session.statements[8]
    assert holds_lake(account, lake) and session.stages == {}
    # the statements that keep a warehouse running, for the benchmark's cost estimate
    ran = [order[int(q.removeprefix("query-")) - 1] for q in loaded.query_ids]
    assert ran == ["select", "delete", "copy", "select"]


def test_overlapping_runs_cannot_touch_each_others_files(lake):
    account = Account()
    second = account.session()
    # The second run starts and finishes while the first is between its PUTs and its COPY
    first = account.session(before="begin", before_hook=lambda: load(second, lake, run_id="b"))
    load(first, lake, run_id="a")
    copies = [sql for s in (first, second) for sql in s.statements if sql.startswith("copy")]
    assert "@bronze.load_a/" in copies[0] and "@bronze.load_b/" in copies[1]
    assert holds_lake(account, lake)


def test_a_stage_of_another_session_is_invisible(lake):
    account = Account()
    one = account.session()
    one.stages["bronze.load_x"] = {}
    other = account.session()
    with pytest.raises(RuntimeError, match="does not exist"):
        other.cursor().execute("copy into bronze.pageviews from @bronze.load_x/pageviews/")


@pytest.mark.parametrize(
    "fault, message",
    [
        ({"put_status": "ERROR"}, "PUT did not upload every file"),
        ({"stored_off_by": {"nike.parquet": -1}}, "incomplete or changed: 2026-10/nike"),
        ({"stored_off_by": {"nike.parquet": -16}}, "incomplete or changed: 2026-10/nike"),
        ({"stored_off_by": {"nike.parquet": 16}}, "incomplete or changed: 2026-10/nike"),
        ({"stored_off_by": {"nike.parquet": -1}, "encryption": "SNOWFLAKE_SSE"}, "incomplete"),
        ({"stored_off_by": {"nike.parquet": -32}, "client": "before_encryption"}, "incomplete"),
        ({"unreported": "puma.parquet"}, "not reported by PUT"),
        ({"lose": "puma.parquet"}, "missing"),
        ({"fail_on": ["put "]}, "simulated failure: put"),
    ],
)
def test_staging_failures_leave_the_table_untouched(lake, fault, message):
    account = Account()
    load(account.session(), lake)
    before = copy.deepcopy(account.table)
    failing = account.session(**fault)
    with pytest.raises(RuntimeError, match=message):
        load(failing, lake)
    assert "begin" not in failing.statements and account.table == before
    assert failing.stages == {} and failing.statements[-1].startswith("drop stage")


@pytest.mark.parametrize("encryption", ["SNOWFLAKE_FULL", "SNOWFLAKE_SSE"])
@pytest.mark.parametrize("client", ["sent", "before_encryption"])
def test_a_complete_upload_is_accepted_whatever_the_stage_encryption(lake, encryption, client):
    account = Account()
    load(account.session(encryption=encryption, client=client), lake)
    assert holds_lake(account, lake)


@pytest.mark.parametrize("encryption", ["SNOWFLAKE_FULL", "SNOWFLAKE_SSE"])
def test_files_put_by_the_real_connector_are_accepted(lake, encryption):
    account = Account()
    load(ConnectorSession(account, {"encryption": encryption}), lake)
    assert holds_lake(account, lake)


@pytest.mark.parametrize("encryption", ["SNOWFLAKE_FULL", "SNOWFLAKE_SSE"])
def test_the_simulated_put_matches_the_real_connector(tmp_path, encryption):
    local = tmp_path / "lake" / "month"
    local.mkdir(parents=True)
    for n in (1024, 1025, 1039, 1040):  # both sides of a block boundary
        (local / f"{n}.parquet").write_bytes(b"x" * n)
    columns, rows, stored = connector_put(local, encryption)
    simulated_rows, simulated_stored = Account().session(encryption=encryption).put(local)
    sizes = [(r[1], int(r[2]), int(r[3]), r[6]) for r in rows]
    assert columns == PUT_COLUMNS and stored == simulated_stored
    assert sizes == [(r[1], r[2], r[3], r[6]) for r in simulated_rows]
    if encryption == "SNOWFLAKE_FULL":
        assert stored == {"1024.parquet": 1040, "1025.parquet": 1040, "1039.parquet": 1040,
                          "1040.parquet": 1056}  # fmt: skip


@pytest.mark.parametrize(
    "put_target_size, list_size", [(287, 288), (274, 288), (295, 304), (288, 304), (299, 304)]
)
def test_sizes_shown_in_the_snowflake_tutorial_are_accepted(put_target_size, list_size):
    """docs.snowflake.com, "Snowflake in 20 minutes": PUT, then LIST of the same five files.
    The files there are gzipped first, so PUT's target_size stands for the file's size."""
    size = put_target_size
    assert encrypted_size(size) == list_size
    assert _upload_is_complete(local=size, source=size, target=size, stored=list_size)


@pytest.mark.parametrize(
    "local, source, target, stored",
    [
        (1024, 1024, 1040, 1024),  # the padding block never arrived
        (1025, 1025, 1040, 1025),  # cut to the source size: not what the client sent
        (1024, 1024, 1040, 1039),
        (1024, 1024, 1024, 1023),
        (1024, 1024, 1024, 1056),  # two blocks more is not padding
        (1024, 1024, 1008, 1008),  # the client sent less than it read
        (1024, 1025, 1040, 1040),  # changed on disk after the scan, hidden by the padding
        (1024, 1024, 0, 0),
    ],
)
def test_an_incomplete_or_changed_file_is_not_complete(local, source, target, stored):
    assert not _upload_is_complete(local, source, target, stored)


@pytest.mark.parametrize(
    "fault, kwargs, message",
    [
        ({"fail_on": ["copy into"]}, {}, "simulated failure: copy"),
        ({"copy_status": "PARTIALLY_LOADED"}, {}, "files not fully loaded"),
        ({"tamper": 1}, {}, "per month"),
        ({}, {"inject_failure_before_commit": True}, "injected failure"),
    ],
)
def test_failures_inside_the_transaction_roll_back(lake, fault, kwargs, message):
    account = Account()
    load(account.session(), lake)
    before = copy.deepcopy(account.table)
    failing = account.session(**fault)
    with pytest.raises(RuntimeError, match=message):
        load(failing, lake, **kwargs)
    assert "rollback" in failing.statements and "commit" not in failing.statements
    assert account.table == before and failing.stages == {}


def test_a_failed_drop_does_not_hide_the_load_error(lake, caplog):
    failing = Account().session(fail_on=["copy into", "drop stage"])
    with pytest.raises(RuntimeError, match="simulated failure: copy"):
        load(failing, lake)
    assert "goes with the session" in caplog.text


def test_a_rerun_after_a_failure_loads_the_lake(lake):
    account = Account()
    with pytest.raises(RuntimeError):
        load(account.session(fail_on=["copy into"]), lake)
    load(account.session(), lake)
    load(account.session(), lake)  # and again: replaced, not appended
    assert holds_lake(account, lake)


@pytest.mark.parametrize(
    "columns, message",
    [
        ({k: v for k, v in TABLE_COLUMNS.items() if k != "views"}, "views missing"),
        ({**TABLE_COLUMNS, "views": "TEXT"}, "views is TEXT, not NUMBER"),
    ],
)
def test_a_drifted_table_is_refused_before_staging(lake, columns, message):
    account = Account()
    account.table, account.columns = {}, columns
    session = account.session()
    with pytest.raises(RuntimeError, match=message):
        load(session, lake)
    assert not any(sql.startswith("create temporary") for sql in session.statements)


def test_an_extra_table_column_only_warns(lake, caplog):
    account = Account()
    account.table, account.columns = {}, {**TABLE_COLUMNS, "note": "TEXT"}
    load(account.session(), lake)
    assert "columns the lake does not fill: note" in caplog.text and holds_lake(account, lake)


def test_empty_lake_fails_before_touching_snowflake(tmp_path):
    session = Account().session()
    with pytest.raises(RuntimeError, match="nothing to load"):
        load(session, tmp_path)
    assert session.statements == []


def test_added_column_is_ignored_like_on_the_other_warehouses(lake, caplog):
    path = next((lake / "pageviews").glob("month=2026-11/*.parquet"))
    pq.write_table(pq.ParquetFile(path).read().append_column("extra", pa.array([1] * 2)), path)
    assert scan_lake(lake).rows == 66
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
    session = Account().session()
    with pytest.raises(RuntimeError, match=message):
        load(session, lake)
    assert session.statements == []


def test_gcs_lake_is_refused():
    with pytest.raises(RuntimeError, match="reads a local lake"):
        scan_lake("gs://bucket/lake")
