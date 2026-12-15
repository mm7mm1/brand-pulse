variable "project_id" {
  type = string
}

variable "region" {
  type    = string
  default = "us-central1"
}

variable "bq_location" {
  description = "BigQuery and lake bucket location - kept equal so external tables can read the lake"
  type        = string
  default     = "US"
}

variable "image_tag" {
  description = "Immutable image tag, e.g. the git commit: `latest` would not roll out a new build, because the job spec would not change"
  type        = string

  validation {
    condition     = var.image_tag != "latest" && length(var.image_tag) > 0
    error_message = "Pass an immutable tag such as the commit SHA, not latest."
  }
}

variable "alert_email" {
  description = "Where pipeline errors are emailed; empty = the alert still fires, visible in Monitoring"
  type        = string
  default     = ""
}

variable "daily_schedule" {
  description = "Main run, UTC. Wikimedia publishes a day's pageviews a few hours after midnight UTC."
  type        = string
  default     = "0 6 * * *"
}

variable "retry_schedule" {
  description = "Second run of the same window: ingestion is idempotent, so it only fills what the morning skipped"
  type        = string
  default     = "0 10 * * *"
}

variable "labels" {
  description = "Added to every resource that supports labels, for cost attribution in the billing export"
  type        = map(string)
  default = {
    app        = "brand-pulse"
    managed_by = "terraform"
  }
}

variable "billing_account_id" {
  description = "Billing account for the optional budget alert (XXXXXX-XXXXXX-XXXXXX); empty = no budget"
  type        = string
  default     = ""
}

variable "monthly_budget_usd" {
  type    = number
  default = 10
}
