# Terraform

Two root modules, each with its own provider, credentials and state:

| Root | Provider | Manages |
|---|---|---|
| `infra/` | `hashicorp/google` ~> 6.10 (locked 6.50.0) | APIs, lake bucket, BigQuery datasets and external table, Artifact Registry, service accounts and IAM, Cloud Run jobs and dashboard, Workflows, Scheduler, alerting, optional budget |
| `infra/snowflake/` | `snowflakedb/snowflake` ~> 2.25 (locked 2.25.0) | resource monitor, warehouse, database, layer schemas, roles, grants, service user |

They are separate roots rather than one, because they fail, change and are authorised
independently: a Snowflake admin key should not be needed to change a Cloud Run job, and a
plan of one should never touch the other.

## State

Both use the `gcs` backend with the bucket passed at `init`, under different prefixes
(`brand-pulse`, `brand-pulse/snowflake`). The state bucket is created once by hand, since
Terraform cannot store its state in a bucket it has not created yet:

```bash
gcloud storage buckets create gs://<project>-tfstate --location=US \
  --uniform-bucket-level-access --public-access-prevention
gcloud storage buckets update gs://<project>-tfstate --versioning
cd infra && terraform init -backend-config="bucket=<project>-tfstate"
```

Versioning keeps every previous state; the GCS backend locks state during a plan or apply.
State holds resource attributes, including the Snowflake user's public key; no private key
or password is ever passed to Terraform.

Validation never touches real state: CI and `make tf-check` run
`terraform init -backend=false` and `terraform validate`.

## Versions and locking

`required_version = ">= 1.6, < 2.0"`; providers are pinned with `~>` and the exact builds
are recorded in `.terraform.lock.hcl` (committed, with hashes for every platform). CI runs
`init -lockfile=readonly`, so a provider upgrade is a reviewed change to the lock file, not
a side effect of a fresh runner.

## Authentication

- Google: Application Default Credentials of whoever runs Terraform. Nothing in the code.
- Snowflake: `SNOWFLAKE_ORGANIZATION_NAME`, `SNOWFLAKE_ACCOUNT_NAME`, `SNOWFLAKE_USER`,
  `SNOWFLAKE_AUTHENTICATOR=SNOWFLAKE_JWT` and `SNOWFLAKE_PRIVATE_KEY` in the environment
  (or a `~/.snowflake` profile). Three provider aliases use the narrowest system role that
  can manage their objects: SYSADMIN for objects, SECURITYADMIN for roles, users and grants,
  ACCOUNTADMIN only for the resource monitor.

## Environments

An environment is a container, not a Terraform workspace: a GCP project per environment
(`-var project_id=...`, its own state bucket), and a Snowflake name prefix per environment
(`-var name_prefix=BRAND_PULSE_DEV` creates `BRAND_PULSE_DEV`, `BRAND_PULSE_DEV_WH`, ...).
Resource names derive from these, so two environments never collide, and dbt targets them
through `GCP_PROJECT` and `SNOWFLAKE_DATABASE`.

## Identity and least privilege

| Identity | Can | Cannot |
|---|---|---|
| `pulse-ingest` (GCP) | read, create, overwrite, delete lake objects | read or write BigQuery, change IAM |
| `pulse-pipeline` (GCP, dbt) | read the lake and bronze, write silver, gold, config, run jobs | write the lake |
| `pulse-orchestrator` | start the two jobs, start the workflow | read data |
| `pulse-dashboard` | read gold and config | read bronze or silver, write anything |
| `BRAND_PULSE_LOADER` | create the stage and table in BRONZE | touch SILVER, GOLD, CONFIG |
| `BRAND_PULSE_TRANSFORMER` | read BRONZE tables, build SILVER, GOLD, CONFIG | write BRONZE |
| `BRAND_PULSE_READER` | read GOLD and CONFIG | read BRONZE or SILVER |

Snowflake schemas use managed access, so grants come from Terraform, not from whichever
role created a table; future grants cover tables created later by another role. The service
user has `default_secondary_roles_option = "NONE"`, so a session holds exactly one role.

Known exception: `gcloud builds submit` runs as the default compute service account, which
receives three roles. A dedicated build service account would remove that grant.

## Lifecycle and accidental deletion

- The lake bucket has `force_destroy = false` and the datasets
  `delete_contents_on_destroy = false`: `terraform destroy` stops while data exists.
- The lake bucket is versioned; noncurrent versions expire after 30 days.
- Stateless resources (jobs, workflow, external table) have deletion protection off, so a
  change that requires replacement can proceed.
- APIs are not disabled on destroy (`disable_on_destroy = false`): other workloads in the
  project may depend on them.

## Drift

Terraform owns infrastructure, not data: dbt creates the tables, the loader creates the
Snowflake stage and bronze table. `terraform plan` against the real state shows drift in
what Terraform owns; tables in the datasets are not drift. The image tag must be immutable
(the commit SHA): with `latest`, a new build left the job spec unchanged, so `apply`
reported no change and the old image kept running.

## Cost controls

| Control | Where |
|---|---|
| Scale to zero dashboard, max 2 instances | `google_cloud_run_v2_service.dashboard` |
| `maximum_bytes_billed` per BigQuery query | `transform/profiles.yml` |
| Image cleanup: delete after 30 days, keep the 10 newest | Artifact Registry `cleanup_policies` (a KEEP policy alone deletes nothing) |
| Labels on every resource for the billing export | provider `default_labels` |
| Optional monthly budget with alerts at 50/90/100% | `google_billing_budget`, when `billing_account_id` is set |
| X-Small warehouse, 60 s auto-suspend, 10 min statement timeout | `snowflake_warehouse.pulse` |
| Monthly credit quota: suspend at 100%, cancel at 110% | `snowflake_resource_monitor.pulse` |
| One day of Time Travel, transient bronze table | `snowflake_database.pulse`, loader DDL |

The budget resource needs `roles/billing.costsManager` on the billing account; with user
credentials, the Budgets API also needs a quota project
(`gcloud auth application-default set-quota-project <project>`).

## Applying

```bash
cd infra
terraform init -backend-config="bucket=<project>-tfstate"
TAG=$(git rev-parse --short HEAD)
terraform apply -var project_id=<project> -var image_tag=$TAG \
  -target=google_project_service.apis -target=google_artifact_registry_repository.pulse \
  -target=google_project_iam_member.builder          # APIs, registry and build roles first
gcloud builds submit .. --tag us-central1-docker.pkg.dev/<project>/brand-pulse/brand-pulse:$TAG
terraform plan -var project_id=<project> -var image_tag=$TAG -out plan.tfplan
terraform apply plan.tfplan
```

`-target` is used once, for bootstrapping: the image must exist before the jobs that run
it. Afterwards every apply is a full plan, reviewed, then applied from the saved plan file.

## Checks

| Check | Command | Runs in |
|---|---|---|
| Formatting | `terraform fmt -check -recursive` | CI, `make tf-check` |
| Schema and references | `terraform init -backend=false && terraform validate` | CI, `make tf-check` |
| Lint (recommended rules, Google values) | `tflint --config infra/.tflint.hcl` | CI |
| Security and policy | `checkov --config-file infra/.checkov.yaml` | CI, `make tf-check` |

Every check checkov skips is listed in `infra/.checkov.yaml` with its reason.
