# Decisions

Short records of the choices that shape the pipeline: the context, the decision, and its cost.
The [README](../README.md) shows the architecture.

## 1. The unit of work is a brand-month slice, replaced whole

**Context.** One API call returns a brand's whole date range, and Wikimedia restates recent
days. Appending daily files would pile up thousands of fragments and double-count restated days.

**Decision.** Ingestion splits each brand's rows by month and replaces that month's parquet file
as a whole: locally by writing next to the live file and renaming over it, on GCS by an upload
that publishes atomically when it completes. A rerun of the same window produces the same files.
Because files are replaced whole, a run fetches whole months whatever window it is given: from
the first day of the first month to the end of the last one, or to yesterday.

**Cost.** A one-day restatement rewrites the whole month's file for that brand. At about 30 rows
per file that is nothing here; with wide or high-volume daily data it would be.

## 2. A failed brand is skipped, never cleared

**Context.** The API rate-limits anonymous bursts, so one brand failing on a given morning is
normal. Failing the run would block every other brand; writing without it would erase its data.

**Decision.** A brand that fails after its retries keeps its previous files. The run writes the
rest and logs one ERROR naming every skipped brand with its cause. Only a run where every brand
failed is an error, and then the lake is not touched. An answer that ends before the days the lake
already holds is a failure too: replacing the files with it would delete days. The publishing
refresh runs with `--strict` instead, so a snapshot never ships a year with a brand missing, or
with one brand's last day behind the others'.

Downstream, a day an active brand is missing from has no share for anyone in its category: shares
of the brands that did arrive would be overstated, and could name the wrong leader. The views stay,
the dashboard shows the category's last complete day, and the next run fills the shares in. A brand
counts from its first day in the data, so a new one does not blank the history before it.

**Cost.** The daily run refetches the month of the last `PULSE_LOOKBACK_DAYS` (3) days. A brand
missing for longer than those days fails the build on staging, before any mart is replaced; a gap
that reaches into an earlier month takes a manual `make backfill`. If the source takes back a day it
had published, the brand is refused with an ERROR on every run until a later day appears; to accept
less for a month that is over, its file has to be deleted by hand first.

## 3. Quiet days are written as zero, up to the last day the API returned

**Context.** The API leaves out days with zero views. If those stayed absent, a missing row could
mean a quiet day or a failed load, and the 7-day windows would count the wrong number of days.

**Decision.** Ingestion writes the missing days as 0 up to the last day the API returned for the
current title. Days after that stay absent, since they may simply not be published yet. The zeros
start at the window start if the lake holds the brand's previous month, and at the first day the
API returned if not: before that the article did not exist, and zeros there would make its first
ordinary days look like buzz.

**Cost.** A day the API drops inside that range because of its own data gap is stored as a real
zero. Nothing downstream can tell the two apart. A series whose first days are truly quiet starts
a few days late.

## 4. A brand is a current title plus its former titles

**Context.** The API counts exact article titles and does not follow redirects. After a rename the
history stays on the old title, and three renamed brands showed a fraction of their real traffic.

**Decision.** The registry lists a current title and the former ones, and their views are summed.
`pulse check-registry` fails if a current title is a redirect or a former one no longer
redirects to it. The daily refresh runs it before the dbt build. `pulse ingest` makes the same
check first and skips such a brand like any failed one, with an ERROR naming it, so the Google
Cloud pipeline, which has no separate check, raises its alert instead of loading a trickle.

**Cost.** A rename on Wikipedia fails the refresh, and the snapshot keeps the previous day until
someone updates the registry row; on Google Cloud the brand's category has no new shares, and
once the brand is more than 3 days behind the build fails, so no category gets new data until the
row is fixed and the image redeployed. If the check itself cannot run, ingestion logs an ERROR and goes on unverified.

## 5. The registry is the dbt seed, read by ingestion too

**Context.** Ingestion and the models must agree on the list of brands and their categories.
Two copies would drift.

**Decision.** `transform/seeds/brands.csv` is the single registry: dbt loads it as a seed and
ingestion reads the same file. Adding a brand is one CSV row and no code change. Retiring one is
`is_active` set to `false`: ingestion stops and its history stays in the marts. Deleting the row
instead fails the build on the staging relationships test for as long as the brand's files are in
the lake, and a `--full-refresh` does not change that.

**Cost.** On Google Cloud the CSV ships inside the container image (`PULSE_BRANDS_CSV` in the
Dockerfile), so a new brand still means building and pushing the image before the next run.

## 6. One dbt project for DuckDB, BigQuery and Snowflake

**Context.** The pipeline has to run with no cloud account (locally, in CI, in the refresh
Action), in the cloud on BigQuery, and on Snowflake.

**Decision.** The same models run on all three, and the differences stay out of the business
logic: the source reads the lake by `external_location` on DuckDB and as `bronze.pageviews`
elsewhere; date arithmetic goes through dbt's `dateadd` and `datediff`; division and averages
through `ratio()` and `type_double()`; per-target configs (incremental strategy, partitioning)
sit in one `config()` block. CI compiles the project for BigQuery and Snowflake without
credentials and parses the result with sqlglot in each dialect.

**Cost.** Every model is limited to SQL all three accept, and a parser is not a warehouse:
CI catches syntax a dialect lacks, not a type or rounding difference. Those show up only in
a live run with reconciliation (`integration.yml`), which has not been executed for BigQuery or
Snowflake.

## 7. An incremental daily mart that replaces whole days

**Context.** Rebuilding `fct_brand_daily` from the whole lake every day is wasteful, but the
source restates recent days.

**Decision.** An incremental run replaces every day within `lookback_days` (3, the same as
ingestion) of the latest date in the table: `insert_overwrite` of day partitions on BigQuery,
`delete+insert` keyed on the day on DuckDB and Snowflake. Replacing days rather than merging
rows means a row that vanished from the source inside the window vanishes from the mart too,
on every engine alike, and BigQuery rewrites three partitions instead of scanning the table
for a merge. A scenario test asserts that incremental runs equal a full rebuild.

**Cost.** A correction older than the window is not picked up; it needs
`dbt build --full-refresh`. Reconciliation against a full rebuild finds such a row by key.

## 8. Buzz events against the brand's own trailing baseline

**Context.** Brands differ in size by orders of magnitude, so a fixed threshold would flag every
day of a big brand and no day of a small one.

**Decision.** A buzz event is a day whose z-score against the previous 28 days is at least 3.
The day itself is excluded, so a spike cannot inflate its own baseline.

**Cost.** Mean and standard deviation are not robust: one past spike widens the baseline for the
next 28 days and can mute a second spike. A median and MAD score is the listed next step.

## 9. A snapshot branch when there is no cloud project

**Context.** A public demo should not depend on a paid cloud project, and a reviewer should be
able to see real numbers without running a backfill.

**Decision.** A daily GitHub Action rebuilds the last 365 days from the API (18 calls), runs the
dbt build with all its tests and freshness, and force-pushes the gold tables as parquet to an
orphan `snapshot` branch. A failed step publishes nothing.

**Cost.** The snapshot keeps no history: each day replaces the last one. The rebuild re-reads a
full year from the API every morning to publish one new day.

## 10. Snowflake gets a copy of the lake, reloaded whole in one transaction

**Context.** DuckDB reads the lake in place and BigQuery through an external table over GCS.
An external stage for Snowflake would need the lake in a cloud bucket and a storage
integration, which a local lake does not have.

**Decision.** `pulse load-snowflake` PUTs the parquet files to an internal stage, then
deletes and re-copies `BRONZE.PAGEVIEWS` inside one transaction, and commits only if the
copied rows, the table count and the sum of views equal the lake's. The table is transient:
it can be rebuilt from the lake, so Fail-safe storage would be paid for nothing.

**Cost.** Every load moves the whole lake (under 1 MB for a year of 15 brands). At a larger size the loader would
track changed slices, or the lake would move to a bucket read through an external stage.

## 11. Double precision for every ratio and average

**Context.** Snowflake divides fixed-point numbers with a limited result scale, so shares came
out with about seven decimals and their sum missed 1 by more than the test's 1e-9. DuckDB's
`FLOAT` is 32-bit, and BigQuery raises on division by zero.

**Decision.** `ratio()` casts both sides to a 64-bit double and wraps the denominator in
`nullif(..., 0)`; averages cast to double first.

**Cost.** Doubles are not exact decimals and floating-point addition is not associative:
engines that sum in a different order can differ in the last bits, so reconciliation
compares doubles with a relative tolerance (1e-9) instead of exactly.

## 12. The lake schema is a contract: added columns are ignored, others fail

**Context.** DuckDB matches parquet columns by name and drops columns it was not asked for;
BigQuery's external table has an explicit schema and does the same. A Snowflake loader that
failed on any change would make the three engines disagree about one file.

**Decision.** All three ignore an added column; a missing or retyped column fails, on
Snowflake before anything is loaded. Using a new column is a deliberate change to
`PAGEVIEWS_SCHEMA`, the BigQuery table schema and the Snowflake DDL together.

**Cost.** A new column in the files is invisible until that change is made.

## 13. Reconciliation pulls the tables and compares them locally

**Context.** The same checks have to run against three engines with different SQL, types and
casing, and a failure has to name the records, not only a count.

**Decision.** Each table is pulled as Arrow, normalised to one type system, and compared in
an in-memory DuckDB: schema, counts, keys, nulls, aggregates, per-dimension sums and a full
outer join on the key, with samples ordered by key.

**Cost.** Memory and transfer grow with table size. Fine for these marts; past them, see 15.

## 14. Two Terraform roots

**Context.** Google Cloud and Snowflake resources need different credentials, change for
different reasons, and fail independently.

**Decision.** `infra/` and `infra/snowflake/` are separate roots with separate state prefixes.

**Cost.** Nothing links the two: the Snowflake names dbt needs are passed by environment
variables (`terraform output environment`), not by Terraform references.

## 15. Hierarchical reconciliation with a checksum defined by the project

**Context.** Pulling whole tables (13) does not scale, and the warehouses' own hash
functions (`hash`, `farm_fingerprint`, `hash()` in Snowflake) give different values for the
same input, so a checksum computed with them cannot be compared across engines.

**Decision.** Each warehouse computes per-partition profiles in SQL: counts, distinct and
null keys, null counts, float statistics, and two sums of slices of the MD5 of a canonical
row string that the project defines (nulls, decimals at a common scale, dates as day
numbers, timestamps as UTC microseconds, strings as exact code points with their length).
MD5 is the one function all three compute identically on the same bytes; a self-test hashes
fixed edge-case rows on each engine before it is trusted, and an engine that fails falls
back to the full comparison. Only mismatched partitions are pulled and compared row by row.
Small tables, and `--exact`, keep the full comparison ([reconciliation.md](reconciliation.md)).

**Cost.** A checksum match is evidence, not proof: sums of hash slices can collide, and
floats are compared by statistics, not per row. Profiles cost one scan per table on each
warehouse.

## 16. Incremental by day for the dense marts, full rebuild for buzz events

**Context.** Incremental runs took most of a full refresh. Per-model timings showed the
cause was not the two table marts but `fct_brand_daily` reading every lake file: DuckDB
cannot prune folders with a bound computed in a subquery.

**Decision.** `fct_brand_daily` adds a literal month bound, read from the table at run
time, so DuckDB opens only the window's folders. `fct_share_of_attention` becomes incremental
by day: it rewrites the lookback window and reads 13 days before it, the furthest back its
window functions look, plus each brand's first day from the whole daily mart, to tell a missing
brand from one that had not started. `fct_buzz_events` stays a table: it is sparse (only days with an
event), so replacing the days present in new data would leave a stale event on a day that
no longer has one; it takes 0.07-0.12 s a run. Two tests fail the build when history
the incremental runs cannot see has changed (a backfill, an old correction, a registry
edit), until a `--full-refresh`.

**Cost.** A Jinja `run_query` before the model compiles; the lookback window still bounds
which corrections a daily run applies.

## 17. A temporary stage per Snowflake load

**Context.** One permanent stage shared by every load let overlapping runs delete or copy
each other's files, and files left by a crashed run stayed behind.

**Decision.** Each load creates a temporary stage named after its run, verifies every PUT
and the stage listing before the transaction, and drops the stage afterwards; Snowflake
drops it with the session anyway. Sizes are compared with what `PUT` reports it sent, not
with the local file: client-side encryption pads every file
([warehouses.md](warehouses.md#how-the-loader-keeps-bronze-consistent)).

**Cost.** Concurrent loads still replace the same table; the last commit wins, and each
has checked its own load.

## 18. Snowflake cost from billed periods, and no measured comparison yet

**Context.** Summing query execution time ignored the 60-second minimum per resume and the
idle time before auto-suspend, which dominate a run of short queries.

**Decision.** `pulse.cost` rebuilds the warehouse's running periods from query start and end
times and the AUTO_SUSPEND setting, bills each at least 60 s, and reports cloud services
separately. Cost figures are labelled as estimates; none is compared across warehouses
until a real run's metering history exists.

The queries come from `query_history_by_user`, because dbt, the loader and each benchmark query
run in sessions of their own; an id the history does not return fails the run instead of costing
nothing.

**Cost.** Still a model: it assumes a dedicated warehouse, suspended at the start, and has not met
a real query history yet.

