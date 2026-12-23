# Cloud integration

Everything in CI runs without credentials: DuckDB builds for real, BigQuery and Snowflake
SQL is only compiled and parsed. `pulse integration` is the step that executes the project
on a real warehouse and checks that it agrees with the DuckDB reference. It has not been
run against BigQuery or Snowflake yet.

## What a run does

A deterministic synthetic lake of 12 brands x 60 days is built into DuckDB (the reference)
and into the target. After each step both reconciliation modes must pass:

| Step | Target does | Also asserted |
|---|---|---|
| full_refresh | load the lake, `dbt build --full-refresh` | |
| correction | the source restates its last 3 days; load, `dbt build` | marts change only on the restated days or later |
| repeat | load and build again, no new data | marts unchanged |
| failure | Snowflake: a load fails before COMMIT; every target: a build fails at its first mart (a lookback no date can hold); BigQuery: a build refused by `maximum_bytes_billed` | bronze (Snowflake) and the marts unchanged |
| recovery | load and build normally | |

Then the run drops what it built: Snowflake tables and views in BRONZE, SILVER, GOLD and
CONFIG of the target database; the four BigQuery datasets and the run's GCS prefix. Cleanup
also runs after a failed step; `--keep` skips it for debugging.

```bash
pulse integration --warehouse duckdb    # the same scenario on a second DuckDB file; in CI
```

The run refuses to start unless `PULSE_INTEGRATION_CONFIRM` names the target: the Snowflake
database, the GCP project, or the path in `duckdb:<path>` when that file already exists.

## Checklist before the first cloud run

**Accounts** - personal only, never an employer's:
- Snowflake: a trial account or a personal paid account.
- GCP: a dedicated project, e.g. `<you>-brand-pulse-dev`, linked to a billing account. The
  BigQuery sandbox cannot run DML, and `dbt` incremental models need MERGE.

**Infrastructure** - isolated development resources:
- Snowflake: `infra/snowflake` applied with `-var name_prefix=BRAND_PULSE_DEV` under its own
  state prefix (`terraform init -backend-config=prefix=brand-pulse/snowflake-dev`). It
  creates a database, an X-Small warehouse with AUTO_SUSPEND 60, a resource monitor
  (`monthly_credit_quota`, default 10 credits, suspends at 100%), the loader, transformer
  and reader roles, and a key-pair service user.
- GCP: the dev project with the BigQuery and Cloud Storage APIs enabled, and one bucket for
  the lake copy with a lifecycle rule that deletes objects after 1 day. The run creates the
  datasets and the external table itself; `infra/` (Cloud Run, Workflows, Scheduler) is not
  needed.

**Permissions**:
- Snowflake: what `infra/snowflake` grants - the loader role USAGE, CREATE TABLE and CREATE
  STAGE on BRONZE; the transformer role SELECT on BRONZE tables, and CREATE TABLE and
  CREATE VIEW on SILVER, GOLD and CONFIG. The loader owns the table and the stage it creates,
  which covers PUT, LIST, DELETE, COPY INTO and DROP. Snowflake documents CREATE STAGE as
  required only for a permanent stage; the grant stays until a real run confirms that. Applying it needs SYSADMIN, SECURITYADMIN
  and, for the resource monitor, ACCOUNTADMIN.
- GCP: a service account with `roles/bigquery.jobUser` and `roles/bigquery.dataOwner` on the
  dev project only (the run creates and deletes datasets), `roles/storage.objectAdmin` on the
  bucket only, and a Workload Identity Federation provider limited to this repository and
  the `bigquery` environment. No key file.

**Credentials** - GitHub environments `snowflake` and `bigquery`, each with a required
reviewer, so every run is approved by hand:

| Environment | Secrets | Variables |
|---|---|---|
| snowflake | `SNOWFLAKE_ACCOUNT`, `SNOWFLAKE_USER`, `SNOWFLAKE_PRIVATE_KEY`, `SNOWFLAKE_PRIVATE_KEY_PASSPHRASE` | `SNOWFLAKE_DATABASE`, `SNOWFLAKE_WAREHOUSE`, `SNOWFLAKE_ROLE`, `SNOWFLAKE_LOADER_ROLE`, `PULSE_INTEGRATION_CONFIRM` (= the dev database) |
| bigquery | none | `GCP_PROJECT`, `GCP_WORKLOAD_IDENTITY_PROVIDER`, `GCP_SERVICE_ACCOUNT`, `PULSE_INTEGRATION_GCS` (`gs://<bucket>/ci`), `PULSE_BQ_LOCATION`, `PULSE_INTEGRATION_CONFIRM` (= the dev project) |

The private key is generated locally (`openssl genrsa 2048 | openssl pkcs8 -topk8 -v2
aes-256-cbc -out rsa_key.p8`), its public half goes to `service_user_public_key`, and the
workflow writes the private half to a 0600 file in `RUNNER_TEMP` that it deletes at the end.

**Estimated cost** - calculated from the scenario, not measured:

| | Basis | Estimate |
|---|---|---|
| Snowflake | about 6 dbt builds, 6 loads and 8 reconciliations of a 720-row dataset: a few hundred short queries that keep an X-Small warehouse running for roughly 5-15 minutes in one period | 0.1-0.25 credits: about 0.3-1 USD at 2-4 USD per credit, within a trial's credits |
| BigQuery | a few hundred queries, each billed at least 10 MB per table it reads: a few GB | under 0.05 USD on demand; 0 inside the monthly free tier |
| GCS | under 1 MB for under a day | under 0.01 USD |

The resource monitor and `maximum_bytes_billed` (1 GB per query by default) cap a run that
goes wrong. Actual usage afterwards: `SNOWFLAKE.ACCOUNT_USAGE.WAREHOUSE_METERING_HISTORY`
(up to 3 hours late) and `region-us.INFORMATION_SCHEMA.JOBS` (`total_bytes_billed`).

**Cleanup** - automatic per run as above. To remove everything afterwards:
`terraform destroy` of the dev Snowflake state (drops the database, warehouse, roles and
user), deleting the GCP dev project or its datasets and bucket, deleting the two GitHub
environments, and deleting the local private key.

## Running it

`integration.yml` is manual (`workflow_dispatch`, choose `snowflake` or `bigquery`) and
waits for the environment's reviewer. The same command runs locally with the variables
above exported:

```bash
PULSE_INTEGRATION_CONFIRM=BRAND_PULSE_DEV pulse integration --warehouse snowflake --report snowflake.json
```
