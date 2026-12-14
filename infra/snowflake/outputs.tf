output "environment" {
  description = "The SNOWFLAKE_* values dbt and the loader expect (account and key are set separately)"
  value = {
    SNOWFLAKE_DATABASE    = snowflake_database.pulse.name
    SNOWFLAKE_WAREHOUSE   = snowflake_warehouse.pulse.name
    SNOWFLAKE_USER        = snowflake_service_user.pipeline.name
    SNOWFLAKE_ROLE        = snowflake_account_role.pulse["transformer"].name
    SNOWFLAKE_LOADER_ROLE = snowflake_account_role.pulse["loader"].name
  }
}

output "reader_role" {
  value = snowflake_account_role.pulse["reader"].name
}
