"""Compile the dbt project for any target without credentials or a network connection.

    python tests/compile_offline.py snowflake /tmp/compiled-snowflake [--incremental]

`dbt compile --no-introspect` still asks the warehouse whether an incremental model already
exists (`is_incremental()` -> `adapter.get_relation`). Here that lookup is answered locally:
"no table yet" by default, or "the table exists" with --incremental, so the incremental branch
of each model is rendered too. That proves the Jinja, the adapter-dispatched macros and the
per-target configs resolve for every warehouse - what CI can check without one.
"""

from __future__ import annotations

import os
import sys
from contextlib import ExitStack
from pathlib import Path
from unittest import mock

TRANSFORM = Path(__file__).resolve().parents[1] / "transform"
# Adapter classes that override get_relation; the base class covers the rest
ADAPTER_CLASSES = {
    "bigquery": "dbt.adapters.bigquery.impl.BigQueryAdapter",
    "snowflake": "dbt.adapters.snowflake.impl.SnowflakeAdapter",
}
# dbt-bigquery opens the 'master' connection eagerly and builds a client, which needs
# Application Default Credentials. A stub client lets compile proceed; any query that
# would reach the warehouse raises on it, so nothing can pass by talking to BigQuery.
CLIENT_FACTORIES = {
    "bigquery": "dbt.adapters.bigquery.connections.create_bigquery_client",
}


# Plain functions, not mocks: dbt's Jinja sandbox refuses to call a MagicMock
def _no_relation(self, *args, **kwargs):
    return None


def _existing_table(self, database, schema, identifier, *args, **kwargs):
    return self.Relation.create(
        database=database, schema=schema, identifier=identifier, type="table"
    )


class _OfflineClient:
    def close(self) -> None:
        pass

    def __getattr__(self, name: str):
        raise RuntimeError(f"offline compile tried to use the BigQuery client: {name}")


def _no_client(credentials):
    return _OfflineClient()


def compile_offline(target: str, target_path: Path, incremental: bool = False) -> None:
    from dbt.cli.main import dbtRunner

    os.environ["DBT_TARGET"] = target
    lookup = _existing_table if incremental else _no_relation
    with ExitStack() as stack:
        stack.enter_context(
            mock.patch("dbt.adapters.base.impl.BaseAdapter.get_relation", new=lookup)
        )
        if target in ADAPTER_CLASSES:
            stack.enter_context(mock.patch(f"{ADAPTER_CLASSES[target]}.get_relation", new=lookup))
        if target in CLIENT_FACTORIES:
            stack.enter_context(mock.patch(CLIENT_FACTORIES[target], new=_no_client))
        result = dbtRunner().invoke(
            [
                "compile",
                "--project-dir", str(TRANSFORM),
                "--profiles-dir", str(TRANSFORM),
                # dbt resolves a relative target path against the project dir, not the cwd
                "--target-path", str(target_path.resolve()),
                "--no-introspect",
                "--no-populate-cache",
                "--no-partial-parse",
                # unit tests need the warehouse to infer fixture column types
                "--exclude", "test_type:unit",
                "--quiet",
            ]
        )  # fmt: skip
    if not result.success:
        raise SystemExit(f"dbt compile for {target} failed: {result.exception}")


if __name__ == "__main__":
    compile_offline(sys.argv[1], Path(sys.argv[2]), incremental="--incremental" in sys.argv[3:])
