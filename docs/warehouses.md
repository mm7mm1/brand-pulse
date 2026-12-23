# Warehouses: DuckDB, BigQuery, Snowflake

One dbt project builds the same models on three engines. Business logic lives in the
models; what differs between engines is confined to configs in `fct_brand_daily`, two macros
in `transform/macros/cross_db.sql`, the way each engine reads bronze, and the reconciliation
normaliser in `src/pulse/reconcile.py`.

| | DuckDB | BigQuery | Snowflake |
|---|---|---|---|
| dbt target | `duckdb` (default) | `bigquery` | `snowflake` |
| Bronze | lake globbed in place (`read_parquet`) | external table over the GCS lake | copy loaded by `pulse load-snowflake` |
| Containers | file `data/warehouse.duckdb`, schemas | project = environment, datasets | database = environment, schemas |
| Auth | none | ADC (service account on Cloud Run) | key pair, from the environment |
| Incremental | `delete+insert` of the lookback days | `insert_overwrite` of day partitions | `delete+insert` of the lookback days |
| Physical layout | none | partitioned by day, clustered by category, brand | none (no clustering key) |
| Verified | built and tested in CI | an earlier version ran daily as a personal deployment until Dec 2026; compiled and parsed in CI | compiled and parsed in CI; never run against an account |

## Engine differences and how they are handled

| Area | Difference | Handling |
|---|---|---|
| Timestamps | `_loaded_at` is TIMESTAMPTZ (DuckDB), TIMESTAMP (BigQuery, always UTC), TIMESTAMP_TZ (Snowflake, per-row offset) | Stored as an instant everywhere. No model formats or truncates it, so the session time zone never changes a result. Freshness compares instants. |
| Time zones | DuckDB and Snowflake sessions have a time zone; BigQuery does not | The Snowflake service user and the loader session run in UTC; DuckDB sessions opened by the tools set `TimeZone = 'UTC'`. Reconciliation converts TIMESTAMP_TZ to UTC in SQL, since Arrow cannot carry per-row offsets. |
| Numeric precision | Snowflake divides fixed-point numbers with a limited result scale (`1.0 * 1 / 3` keeps about 7 decimals); DuckDB `FLOAT` is 32-bit; BigQuery `FLOAT64` | `ratio()` and `type_double()` cast to 64-bit floating point before dividing or averaging. Without this, the shares-sum-to-one test fails on Snowflake by ~1e-7. |
| Rounding | `round()` on doubles rounds half away from zero on all three, but summation order differs | Reconciliation compares doubles with a relative tolerance of 1e-9, and rounded columns (`lift`, `z_score`, `baseline_views`) with one rounding unit. |
| Date functions | `dateadd`/`datediff` are spelled differently | dbt's cross-database `dateadd` and `datediff`; benchmark queries use `extract()` and `cast('YYYY-MM-DD' as date)`, which all three accept. |
| Window functions | Snowflake has no named `WINDOW` clause | The window is a Jinja variable written into each `OVER (...)`. The sqlglot check in CI rejects a named window in Snowflake SQL. |
| Division by zero | BigQuery and Snowflake raise; DuckDB returns NULL | `nullif(denominator, 0)` inside `ratio()`: NULL on every engine. |
| Identifier casing | Snowflake folds unquoted identifiers to upper case | Nothing is quoted: seeds use `quote_columns: false`, the loader creates unquoted objects, Terraform names are upper-case. Reconciliation lower-cases column names. |
| Strings | Collation and case sensitivity are engine defaults (case-sensitive on all three) | No model compares or transforms strings beyond equality on IDs. |
| Null semantics | Same three-valued logic; aggregates skip NULLs on all three | `expression_is_true` treats a NULL result as a failure, so `views >= 0` also rejects NULL views. |
| JSON | `JSON`, `VARIANT`, DuckDB `JSON` differ in functions and typing | Not used in the warehouse by design: the API's JSON is parsed in Python and the lake is typed parquet. |
| Merge behaviour | `merge` needs unique source keys (Snowflake raises on nondeterministic merges); `merge` never deletes target rows the batch lacks | All three replace whole days instead of merging rows, so a row that disappears from the source inside the lookback also disappears from the mart. |
| Schema changes | DuckDB and BigQuery match parquet columns by name and ignore extra ones | The Snowflake loader does the same: an added column is logged and ignored, a missing or retyped one fails before loading. `on_schema_change='append_new_columns'` on the incremental mart. |

## Snowflake setup

Nothing in CI or the tests needs a Snowflake account. To run it live:

1. Key pair for the service user (the private key stays outside the repository):

   ```bash
   openssl genrsa 2048 | openssl pkcs8 -topk8 -v2 aes-256-cbc -inform PEM -out ~/.ssh/brand_pulse_snowflake.p8
   openssl rsa -in ~/.ssh/brand_pulse_snowflake.p8 -pubout | grep -v "PUBLIC KEY" | tr -d '\n'
   ```

2. Account objects, with an admin's credentials in `SNOWFLAKE_*` provider variables
   (see [terraform.md](terraform.md#authentication)):

   ```bash
   cd infra/snowflake
   terraform init -backend-config="bucket=<state-bucket>"
   terraform apply -var service_user_public_key="<output of step 1>"
   terraform output environment
   ```

3. Environment for dbt and the loader (`.env.example` lists every variable):
   `SNOWFLAKE_ACCOUNT=<org>-<account>`, `SNOWFLAKE_USER`, `SNOWFLAKE_PRIVATE_KEY_PATH`,
   `SNOWFLAKE_PRIVATE_KEY_PASSPHRASE`, plus the role, warehouse and database names.

4. Load, build, compare:

   ```bash
   make setup-cloud
   make sample transform           # DuckDB reference build
   make build-snowflake            # pulse load-snowflake, then dbt build --target snowflake
   make reconcile RIGHT=snowflake
   ```

### How the loader keeps bronze consistent

| Outside any transaction | Inside one transaction |
|---|---|
| validate the lake files and the table's columns | `BEGIN` |
| `CREATE TEMPORARY STAGE bronze.load_<run>` | `DELETE FROM bronze.pageviews` |
| `PUT` each month, check every result row is `UPLOADED` | `COPY INTO ... FORCE = TRUE ON_ERROR = ABORT_STATEMENT`, check every file `LOADED` |
| `LIST` the stage, check every file is there and complete | rows and sum of views, overall and per month, equal the lake's |
| `DROP STAGE` (also after a failure) | `COMMIT`, or `ROLLBACK` on any failure |

Stage operations are not transactional, which is why they all happen before `BEGIN`: an
interrupted or partial upload fails a PUT or the LIST check and leaves the table untouched.
From `DELETE` to `COMMIT` everything rolls back together, so `BRONZE.PAGEVIEWS` holds the
previous load or this one, never a mix. A process killed inside the transaction never
commits it: Snowflake aborts the detached transaction (after four hours by default, at once
with `SYSTEM$ABORT_TRANSACTION`), and until then its table lock makes the next load wait.

What "complete" means: the stage usually holds more bytes than the disk. Internal stages
default to [`SNOWFLAKE_FULL`](https://docs.snowflake.com/en/sql-reference/sql/create-stage):
the client encrypts each file before uploading it, and AES padding adds 1 to 16 bytes.
`AUTO_COMPRESS = FALSE` only turns gzip off. `LIST` reports the stored size, so the loader
compares three numbers per file:

- `source_size` from `PUT` equals the size on disk when the lake was scanned;
- when `target_size` from `PUT` is larger, the client reported what it sent, and `LIST`
  shows exactly that (connector 4.x);
- when the two are equal, `LIST` shows that size (`SNOWFLAKE_SSE`, no client-side
  encryption) or that size padded (older clients report the size before encrypting it).

A size proves length, not content, and `LIST`'s MD5 is of the encrypted file, so it cannot
be compared with the local one. Content is checked after `COPY`, by rows and sums.

The stage is temporary and named after the run: other sessions cannot see it, so
overlapping runs never read or delete each other's files, and Snowflake drops it with the
session even if the process dies before its own `DROP`. Overlapping runs still both replace
the table; Snowflake serialises their `DELETE`s on the table lock, each verifies its own
load before committing, and the last commit wins. Reruns are safe: the table is replaced,
and `FORCE = TRUE` makes `COPY` ignore the load metadata that would otherwise skip files
it has seen. The loader prints a SHA-256 fingerprint of the lake files, so two warehouses
can be shown to have loaded identical input.

`tests/test_snowflake_load.py` checks these paths against a simulated account (temporary
stages per session, client-side encryption, result rows, rollback, injected failures at
each step). Two tests also run the connector's own `PUT` code offline, against a local
directory. What a real account returns is exercised only by `pulse integration`
([integration.md](integration.md)), which has not run yet.
An earlier version used a permanent stage `bronze.lake`; it is no longer used and can be
dropped.

## BigQuery setup

`infra/` creates the datasets, the external table over the lake bucket and the Cloud Run
jobs ([terraform.md](terraform.md)). For a local run against a project:

```bash
gcloud auth application-default login
export GCP_PROJECT=<project>
make setup-cloud
make build-bigquery
make reconcile RIGHT=bigquery:$GCP_PROJECT
```

Every query runs with `maximum_bytes_billed` (1 GB unless `PULSE_BQ_MAX_BYTES_BILLED` says
otherwise), so a mistaken full scan of something large fails instead of being billed.
An environment is a project: development, CI and the daily deployment never share datasets.
