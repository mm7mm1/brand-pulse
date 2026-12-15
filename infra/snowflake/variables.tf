variable "name_prefix" {
  description = "Prefix of every account-level object: one account can hold several environments (BRAND_PULSE, BRAND_PULSE_DEV)"
  type        = string
  default     = "BRAND_PULSE"

  validation {
    condition     = can(regex("^[A-Z][A-Z0-9_]*$", var.name_prefix))
    error_message = "Use an upper-case unquoted identifier, so dbt and the loader need no quoting."
  }
}

variable "warehouse_size" {
  description = "Thousands of rows need no more than X-Small; a size up doubles the credit rate"
  type        = string
  default     = "XSMALL"

  validation {
    condition     = contains(["XSMALL", "SMALL", "MEDIUM"], var.warehouse_size)
    error_message = "XSMALL, SMALL or MEDIUM: larger sizes are a deliberate change, not a default."
  }
}

variable "auto_suspend_seconds" {
  description = "Idle seconds before the warehouse suspends; billing is per second with a 60 s minimum per resume"
  type        = number
  default     = 60
}

variable "monthly_credit_quota" {
  description = "Credits per calendar month before the resource monitor suspends the warehouse"
  type        = number
  default     = 10
}

variable "service_user_public_key" {
  description = "RSA public key (PEM body, no header lines) of the service user; the private key never leaves its owner"
  type        = string
  default     = ""
}

variable "monitor_notify_users" {
  description = "Snowflake users emailed at 75% and 90% of the credit quota (they must have verified emails)"
  type        = list(string)
  default     = []
}
