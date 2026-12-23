"""Read-only sessions on the three warehouses, for reconciliation and benchmarks.

A session runs a query and returns Arrow, plus whatever the engine reports about the
work it did. Each client library is an optional extra, imported only when its warehouse
is used, so the DuckDB path needs no cloud packages and no credentials.

Warehouse specs on the command line:
    duckdb:<path>          a DuckDB file (read-only)
    bigquery:<project>     Application Default Credentials
    snowflake              SNOWFLAKE_* environment variables, see docs/warehouses.md
"""

from __future__ import annotations

import os
import time
from dataclasses import dataclass, field
from typing import Any, Protocol

import pyarrow as pa

from pulse.config import REPO_ROOT

TRANSFORM_DIR = REPO_ROOT / "transform"


@dataclass
class QueryStats:
    """What a query cost, as far as the engine reports it. None means not reported."""

    seconds: float
    bytes_scanned: int | None = None
    bytes_billed: int | None = None
    query_id: str | None = None
    extra: dict[str, Any] = field(default_factory=dict)


class Session(Protocol):
    kind: str

    def table_ref(self, schema: str, table: str) -> str: ...

    def query(self, sql: str) -> tuple[pa.Table, QueryStats]: ...

    def close(self) -> None: ...


def require_env(name: str) -> str:
    value = os.environ.get(name, "")
    if not value:
        raise RuntimeError(f"{name} is not set - see docs/warehouses.md")
    return value


def target_identity(spec: str) -> str:
    """The name a confirmation must repeat: the Snowflake database, the GCP project or the
    DuckDB file a command would write to."""
    kind, _, location = spec.partition(":")
    if kind == "snowflake":
        return os.environ.get("SNOWFLAKE_DATABASE", "BRAND_PULSE")
    if kind == "bigquery":
        return location or os.environ.get("GCP_PROJECT", "")
    return location


def confirm_target(kind: str, identity: str, action: str) -> None:
    """Refuse to overwrite a target nobody named. The integration run and the benchmark build
    synthetic data over whatever the environment points at, which by default is the real one."""
    if not identity or os.environ.get("PULSE_INTEGRATION_CONFIRM") != identity:
        raise RuntimeError(
            f"refusing to {action} {kind} {identity!r}: set PULSE_INTEGRATION_CONFIRM={identity} "
            "if it is an isolated development target"
        )


class DuckDBSession:
    kind = "duckdb"

    def __init__(self, path: str, read_only: bool = True):
        import duckdb

        if not os.path.exists(path):
            raise RuntimeError(f"DuckDB file {path} does not exist - run the dbt build first")
        # read_only=False only to share a file that dbt-duckdb already holds open in this
        # process (benchmarks and scenario tests run dbt in-process): DuckDB refuses a
        # second connection to one file with a different configuration
        self.con = duckdb.connect(path, read_only=read_only)
        # TIMESTAMPTZ values come back in the session time zone; UTC keeps them comparable
        self.con.execute("set TimeZone = 'UTC'")
        # The staging view keeps the lake glob as dbt wrote it, relative to transform/
        self.con.execute(f"set file_search_path = '{TRANSFORM_DIR}'")

    def table_ref(self, schema: str, table: str) -> str:
        return f"{schema}.{table}"

    def query(self, sql: str) -> tuple[pa.Table, QueryStats]:
        started = time.perf_counter()
        table = self.con.execute(sql).arrow()
        return table, QueryStats(seconds=time.perf_counter() - started)

    def close(self) -> None:
        self.con.close()


class BigQuerySession:
    kind = "bigquery"

    def __init__(self, project: str, use_cache: bool = True):
        from google.cloud import bigquery

        self.bigquery = bigquery
        self.project = project
        self.client = bigquery.Client(project=project)
        self.use_cache = use_cache
        max_bytes = os.environ.get("PULSE_BQ_MAX_BYTES_BILLED", "1000000000")
        self.max_bytes_billed = int(max_bytes)

    def table_ref(self, schema: str, table: str) -> str:
        return f"`{self.project}.{schema}.{table}`"

    def query(self, sql: str) -> tuple[pa.Table, QueryStats]:
        config = self.bigquery.QueryJobConfig(
            use_query_cache=self.use_cache, maximum_bytes_billed=self.max_bytes_billed
        )
        started = time.perf_counter()
        job = self.client.query(sql, job_config=config)
        table = job.to_arrow()
        return table, QueryStats(
            seconds=time.perf_counter() - started,
            bytes_scanned=job.total_bytes_processed,
            bytes_billed=job.total_bytes_billed,
            query_id=job.job_id,
            extra={"slot_millis": job.slot_millis, "cache_hit": job.cache_hit},
        )

    def close(self) -> None:
        self.client.close()


def snowflake_connection(role: str | None = None) -> Any:
    """Key-pair auth when SNOWFLAKE_PRIVATE_KEY_PATH is set, browser SSO otherwise.

    The session runs in UTC so TIMESTAMP_TZ values carry +00:00, and every query is tagged
    so it can be found in QUERY_HISTORY for cost attribution.
    """
    import snowflake.connector

    params: dict[str, Any] = {
        "account": require_env("SNOWFLAKE_ACCOUNT"),
        "user": require_env("SNOWFLAKE_USER"),
        "role": role or os.environ.get("SNOWFLAKE_ROLE", "BRAND_PULSE_TRANSFORMER"),
        "warehouse": os.environ.get("SNOWFLAKE_WAREHOUSE", "BRAND_PULSE_WH"),
        "database": os.environ.get("SNOWFLAKE_DATABASE", "BRAND_PULSE"),
        "session_parameters": {"TIMEZONE": "UTC", "QUERY_TAG": "brand_pulse"},
    }
    key_path = os.environ.get("SNOWFLAKE_PRIVATE_KEY_PATH")
    if key_path:
        params["private_key_file"] = key_path
        passphrase = os.environ.get("SNOWFLAKE_PRIVATE_KEY_PASSPHRASE")
        if passphrase:
            params["private_key_file_pwd"] = passphrase
    else:
        params["authenticator"] = os.environ.get("SNOWFLAKE_AUTHENTICATOR", "externalbrowser")
    return snowflake.connector.connect(**params)


class SnowflakeSession:
    kind = "snowflake"

    def __init__(self, use_cache: bool = True, connection: Any = None):
        self.con = connection or snowflake_connection()
        self.query_ids: list[str] = []  # everything this session ran, for cost attribution
        if not use_cache:
            # The result cache would answer a repeated query without touching the warehouse
            self.con.cursor().execute("alter session set use_cached_result = false")

    def table_ref(self, schema: str, table: str) -> str:
        return f"{schema}.{table}"

    def query(self, sql: str) -> tuple[pa.Table, QueryStats]:
        started = time.perf_counter()
        cur = self.con.cursor()
        cur.execute(sql)
        self.query_ids.append(cur.sfqid)
        table = cur.fetch_arrow_all(force_return_table=True)
        return table, QueryStats(seconds=time.perf_counter() - started, query_id=cur.sfqid)

    def close(self) -> None:
        self.con.close()


def open_session(spec: str, use_cache: bool = True) -> Session:
    kind, _, location = spec.partition(":")
    if kind == "duckdb":
        return DuckDBSession(location or "data/warehouse.duckdb")
    if kind == "bigquery":
        return BigQuerySession(location or require_env("GCP_PROJECT"), use_cache=use_cache)
    if kind == "snowflake":
        return SnowflakeSession(use_cache=use_cache)
    raise ValueError(
        f"unknown warehouse {spec!r}: use duckdb:<path>, bigquery:<project> or snowflake"
    )
