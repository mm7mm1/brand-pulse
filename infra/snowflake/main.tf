locals {
  database = var.name_prefix
  # Same layers as the BigQuery datasets in ../main.tf, folded to upper case
  layers = ["BRONZE", "SILVER", "GOLD", "CONFIG"]
  roles = {
    loader      = "${var.name_prefix}_LOADER"      # pulse load-snowflake: writes BRONZE only
    transformer = "${var.name_prefix}_TRANSFORMER" # dbt: reads BRONZE, builds SILVER, GOLD, CONFIG
    reader      = "${var.name_prefix}_READER"      # dashboards and analysts: GOLD and CONFIG
  }
}

# --- Cost guard -------------------------------------------------------------------------

resource "snowflake_resource_monitor" "pulse" {
  provider        = snowflake.accountadmin
  name            = "${var.name_prefix}_MONITOR"
  credit_quota    = var.monthly_credit_quota
  frequency       = "MONTHLY"
  start_timestamp = "IMMEDIATELY"
  notify_triggers = [75, 90]
  notify_users    = var.monitor_notify_users
  # At 100% running queries finish and the warehouse suspends; at 110% they are cancelled
  suspend_trigger           = 100
  suspend_immediate_trigger = 110
}

resource "snowflake_warehouse" "pulse" {
  name                = "${var.name_prefix}_WH"
  warehouse_size      = var.warehouse_size
  auto_suspend        = var.auto_suspend_seconds
  auto_resume         = "true"
  initially_suspended = true
  resource_monitor    = snowflake_resource_monitor.pulse.name
  # A runaway query fails after 10 minutes instead of burning the monthly quota
  statement_timeout_in_seconds = 600
  comment                      = "brand-pulse: loads, dbt builds and dashboard reads"
}

# --- Database and layers ----------------------------------------------------------------

resource "snowflake_database" "pulse" {
  name                           = local.database
  drop_public_schema_on_creation = true
  # Every table is rebuilt from the lake; one day of Time Travel covers an operator error
  # without paying for weeks of changed micro-partitions
  data_retention_time_in_days = 1
  comment                     = "brand-pulse: bronze copy of the lake, silver views, gold marts"
}

resource "snowflake_schema" "layer" {
  for_each = toset(local.layers)
  database = snowflake_database.pulse.name
  name     = each.value
  # Grants are made here, centrally, not by whichever role created an object
  with_managed_access = true
}

# --- Roles -------------------------------------------------------------------------------

resource "snowflake_account_role" "pulse" {
  provider = snowflake.securityadmin
  for_each = local.roles
  name     = each.value
  comment  = "brand-pulse ${each.key}"
}

# Custom roles roll up to SYSADMIN, so administrators can manage what they create
resource "snowflake_grant_account_role" "to_sysadmin" {
  provider         = snowflake.securityadmin
  for_each         = snowflake_account_role.pulse
  role_name        = each.value.name
  parent_role_name = "SYSADMIN"
}

resource "snowflake_grant_privileges_to_account_role" "warehouse_usage" {
  provider          = snowflake.securityadmin
  for_each          = snowflake_account_role.pulse
  account_role_name = each.value.name
  privileges        = ["USAGE"]
  on_account_object {
    object_type = "WAREHOUSE"
    object_name = snowflake_warehouse.pulse.name
  }
}

resource "snowflake_grant_privileges_to_account_role" "database_usage" {
  provider          = snowflake.securityadmin
  for_each          = snowflake_account_role.pulse
  account_role_name = each.value.name
  privileges        = ["USAGE"]
  on_account_object {
    object_type = "DATABASE"
    object_name = snowflake_database.pulse.name
  }
}

locals {
  # role -> schema -> privileges on the schema itself. The loader owns the table and the
  # stage it creates, so it needs no grants on them. Snowflake documents CREATE STAGE as
  # required only for permanent stages; the loader's are temporary, and the grant can go
  # once a run on a real account has confirmed it.
  schema_grants = merge(
    { "loader.BRONZE" = { role = "loader", schema = "BRONZE", privileges = ["USAGE", "CREATE TABLE", "CREATE STAGE"] } },
    { "transformer.BRONZE" = { role = "transformer", schema = "BRONZE", privileges = ["USAGE"] } },
    {
      for s in ["SILVER", "GOLD", "CONFIG"] : "transformer.${s}" => {
        role = "transformer", schema = s, privileges = ["USAGE", "CREATE TABLE", "CREATE VIEW"]
      }
    },
    { for s in ["GOLD", "CONFIG"] : "reader.${s}" => { role = "reader", schema = s, privileges = ["USAGE"] } },
  )
  # Tables created later by another role: the loader's BRONZE.PAGEVIEWS for dbt,
  # dbt's marts and seed for readers
  future_selects = merge(
    { "transformer.BRONZE.TABLES" = { role = "transformer", schema = "BRONZE", plural = "TABLES" } },
    {
      for pair in setproduct(["GOLD", "CONFIG"], ["TABLES", "VIEWS"]) :
      "reader.${pair[0]}.${pair[1]}" => { role = "reader", schema = pair[0], plural = pair[1] }
    },
  )
}

resource "snowflake_grant_privileges_to_account_role" "schema" {
  provider          = snowflake.securityadmin
  for_each          = local.schema_grants
  account_role_name = snowflake_account_role.pulse[each.value.role].name
  privileges        = each.value.privileges
  on_schema {
    schema_name = snowflake_schema.layer[each.value.schema].fully_qualified_name
  }
}

resource "snowflake_grant_privileges_to_account_role" "future_select" {
  provider          = snowflake.securityadmin
  for_each          = local.future_selects
  account_role_name = snowflake_account_role.pulse[each.value.role].name
  privileges        = ["SELECT"]
  on_schema_object {
    future {
      object_type_plural = each.value.plural
      in_schema          = snowflake_schema.layer[each.value.schema].fully_qualified_name
    }
  }
}

# --- Service user ------------------------------------------------------------------------

# One key-pair user for the jobs. It holds the loader and transformer roles and uses one
# per session (SNOWFLAKE_LOADER_ROLE / SNOWFLAKE_ROLE); secondary roles are off so a session
# never has more privilege than the role it asked for. A larger setup would give each job
# its own user and key.
resource "snowflake_service_user" "pipeline" {
  provider                       = snowflake.securityadmin
  name                           = "${var.name_prefix}_SVC"
  comment                        = "brand-pulse loader and dbt"
  rsa_public_key                 = var.service_user_public_key == "" ? null : var.service_user_public_key
  default_role                   = snowflake_account_role.pulse["transformer"].name
  default_warehouse              = snowflake_warehouse.pulse.name
  default_namespace              = "${local.database}.SILVER"
  default_secondary_roles_option = "NONE"
  # TIMESTAMP_TZ values written and compared in UTC, like DuckDB and BigQuery
  timezone = "UTC"
}

resource "snowflake_grant_account_role" "pipeline_user" {
  provider  = snowflake.securityadmin
  for_each  = toset(["loader", "transformer"])
  role_name = snowflake_account_role.pulse[each.key].name
  user_name = snowflake_service_user.pipeline.name
}
