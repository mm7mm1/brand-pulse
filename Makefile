VENV := .venv
BIN  := $(CURDIR)/$(VENV)/bin
DBT  := cd transform && DBT_PROFILES_DIR=. $(BIN)/dbt
CHECKOV := $(CURDIR)/.venv-checkov/bin/checkov

.PHONY: setup setup-cloud ingest backfill transform freshness pipeline dashboard test lint \
	typecheck sample docs sql-check load-snowflake build-snowflake build-bigquery reconcile \
	bench tf-check

setup:                ## local env: ingestion, dbt-duckdb, dashboard, dev tools - no cloud packages
	python3.11 -m venv $(VENV)
	$(BIN)/pip install -e ".[transform,dashboard,dev]"

setup-cloud: setup    ## add the BigQuery and Snowflake adapters and clients
	$(BIN)/pip install -e ".[transform,bigquery,snowflake,dashboard,dev]"

ingest:               ## daily run: refetch the lookback window
	$(BIN)/pulse ingest

backfill:             ## make backfill START=2025-11-01 END=2026-11-09 [BRAND=nike]
	$(BIN)/pulse ingest --start $(START) --end $(END) $(if $(BRAND),--brand $(BRAND))
	$(DBT) build --full-refresh

transform:            ## dbt build on DuckDB: seeds, models, unit + data tests
	$(DBT) build

freshness:
	$(DBT) source freshness

pipeline: ingest transform freshness

dashboard:
	$(BIN)/streamlit run dashboard/app.py

test:                 ## pytest: unit, dbt scenarios on DuckDB, SQL portability (needs setup-cloud)
	$(BIN)/pytest -q

lint:
	$(BIN)/ruff check src tests dashboard
	$(BIN)/ruff format --check src tests dashboard

typecheck:            ## mypy in its own venv: it and dbt-core need incompatible pathspec versions
	python3.11 -m venv .venv-typecheck
	.venv-typecheck/bin/pip install -q -e ".[dashboard,typecheck]"
	.venv-typecheck/bin/mypy

sample:               ## synthetic lake for offline runs (what CI builds on)
	$(BIN)/python tests/make_sample_lake.py data/lake

docs:                 ## dbt docs with the lineage graph
	$(DBT) docs generate && $(DBT) docs serve

sql-check:            ## compile for BigQuery and Snowflake without credentials
	$(BIN)/python tests/compile_offline.py bigquery transform/target/offline-bigquery --incremental
	$(BIN)/python tests/compile_offline.py snowflake transform/target/offline-snowflake --incremental

load-snowflake:       ## lake -> Snowflake bronze (SNOWFLAKE_* env, see docs/warehouses.md)
	$(BIN)/pulse load-snowflake

build-snowflake: load-snowflake
	$(DBT) build --target snowflake

build-bigquery:       ## needs GCP_PROJECT and the lake in the bucket the external table reads
	$(DBT) build --target bigquery

reconcile:            ## make reconcile RIGHT=snowflake [LEFT=duckdb:data/warehouse.duckdb]
	$(BIN)/pulse reconcile $(or $(LEFT),duckdb:data/warehouse.duckdb) $(RIGHT) \
		--report data/reconciliation.md --json data/reconciliation.json

bench:                ## make bench [BRANDS=15 DAYS=365 REPEATS=5]; cloud overwrites its target: docs/benchmarks.md
	$(BIN)/pulse bench --warehouse $(or $(WAREHOUSE),duckdb) --brands $(or $(BRANDS),15) \
		--days $(or $(DAYS),365) --repeats $(or $(REPEATS),5) $(ARGS)

tf-check:             ## fmt, init without backend, validate, checkov - never touches real state
	cd infra && terraform fmt -check -recursive
	cd infra && terraform init -backend=false -input=false >/dev/null && terraform validate
	cd infra/snowflake && terraform init -backend=false -input=false >/dev/null && terraform validate
	test -x $(CHECKOV) || (python3.11 -m venv .venv-checkov && .venv-checkov/bin/pip install -q checkov==3.2.469)
	$(CHECKOV) --config-file infra/.checkov.yaml
