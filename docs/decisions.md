# Decisions

Short records of the choices that shape the pipeline: the context, the decision, and its cost.
The [README](../README.md) shows the architecture.

## 1. The unit of work is a brand-month slice, replaced whole

**Context.** One API call returns a brand's whole date range, and Wikimedia restates recent
days. Appending daily files would pile up thousands of fragments and double-count restated days.

**Decision.** Ingestion splits each brand's rows by month and replaces that month's parquet file
as a whole: locally by writing next to the live file and renaming over it, on GCS by an upload
that publishes atomically when it completes. A rerun of the same window produces the same files.

**Cost.** A one-day restatement rewrites the whole month's file for that brand. At about 30 rows
per file that is nothing here; with wide or high-volume daily data it would be.

## 2. A failed brand is skipped, never cleared

**Context.** The API rate-limits anonymous bursts, so one brand failing on a given morning is
normal. Failing the run would block every other brand; writing without it would erase its data.

**Decision.** A brand that fails after its retries keeps its previous files. The run writes the
rest and logs one ERROR naming every skipped brand with its cause. Only a run where every brand
failed is an error, and then the lake is not touched. The publishing refresh runs with `--strict`
instead, so a snapshot never ships a year with a brand missing.

**Cost.** The daily run refetches only the last `PULSE_LOOKBACK_DAYS` (3). A brand that keeps
failing for longer leaves a gap the next runs do not reach; the dbt test for missing days
catches it, and closing it takes a manual `make backfill`.

## 3. Quiet days are written as zero, up to the last day the API returned

**Context.** The API leaves out days with zero views. If those stayed absent, a missing row could
mean a quiet day or a failed load, and the 7-day windows would count the wrong number of days.

**Decision.** Ingestion writes the missing days as 0 between the window start and the last day
the API returned. Days after that stay absent, since they may simply not be published yet.

**Cost.** A day the API drops inside that range because of its own data gap is stored as a real
zero. Nothing downstream can tell the two apart.

## 4. A brand is a current title plus its former titles

**Context.** The API counts exact article titles and does not follow redirects. After a rename the
history stays on the old title, and three renamed brands showed a fraction of their real traffic.

**Decision.** The registry lists a current title and the former ones, and their views are summed.
`pulse check-registry` fails if a current title is a redirect or a former one no longer
redirects to it. The daily refresh runs it before the dbt build.

**Cost.** A rename on Wikipedia fails the refresh, and the snapshot keeps the previous day until
someone updates the registry row.

## 5. The registry is the dbt seed, read by ingestion too

**Context.** Ingestion and the models must agree on the list of brands and their categories.
Two copies would drift.

**Decision.** `transform/seeds/brands.csv` is the single registry: dbt loads it as a seed and
ingestion reads the same file. Adding a brand is one CSV row and no code change.

**Cost.** On Google Cloud the CSV ships inside the container image (`PULSE_BRANDS_CSV` in the
Dockerfile), so a new brand still means building and pushing the image before the next run.

## 6. One dbt project for DuckDB and BigQuery

**Context.** The pipeline has to run with no cloud account (locally, in CI, in the refresh
Action) and in production on BigQuery.

**Decision.** The same models run on both, and the differences stay out of the SQL. The source
reads the lake by one `external_location` (a local glob for DuckDB, an external table over GCS
for BigQuery), `fct_brand_daily` uses `merge` on BigQuery and `delete+insert` on DuckDB, and date
arithmetic goes through dbt's cross-database `dateadd` and `datediff`.

**Cost.** Every model is limited to SQL both engines accept, and CI proves only the DuckDB side.
A BigQuery-only failure shows up at the first cloud run.

## 7. An incremental daily mart with a restatement lookback

**Context.** Rebuilding `fct_brand_daily` from the whole lake every day is wasteful, but the
source restates recent days.

**Decision.** An incremental run rebuilds the last `lookback_days` (3, the same as ingestion)
before the latest date in the table, keyed on brand and day.

**Cost.** A backfill of older months is not picked up incrementally; it needs
`dbt build --full-refresh`.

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
