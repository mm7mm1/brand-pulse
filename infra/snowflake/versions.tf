terraform {
  required_version = ">= 1.6, < 2.0"

  required_providers {
    snowflake = {
      source  = "snowflakedb/snowflake"
      version = "~> 2.25"
    }
  }

  # Same state bucket as infra/, its own prefix:
  #   terraform init -backend-config="bucket=<state-bucket>"
  backend "gcs" {
    prefix = "brand-pulse/snowflake"
  }
}

# Credentials come from the environment, never from this code or its variables:
#   SNOWFLAKE_ORGANIZATION_NAME, SNOWFLAKE_ACCOUNT_NAME, SNOWFLAKE_USER,
#   SNOWFLAKE_AUTHENTICATOR=SNOWFLAKE_JWT, SNOWFLAKE_PRIVATE_KEY (or a ~/.snowflake profile).
# Each alias uses the narrowest system role that can manage its objects.
provider "snowflake" {
  role = "SYSADMIN" # warehouse, database, schemas
}

provider "snowflake" {
  alias = "securityadmin" # roles, the service user and grants
  role  = "SECURITYADMIN"
}

provider "snowflake" {
  alias = "accountadmin" # only resource monitors require it
  role  = "ACCOUNTADMIN"
}
