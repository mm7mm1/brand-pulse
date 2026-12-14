output "lake_bucket" {
  value = google_storage_bucket.lake.name
}

output "image" {
  value = local.image
}

output "workflow" {
  value = google_workflows_workflow.pipeline.id
}

output "dashboard_url" {
  value = google_cloud_run_v2_service.dashboard.uri
}

output "service_accounts" {
  value = {
    ingest       = google_service_account.ingest.email
    dbt          = google_service_account.pipeline.email
    orchestrator = google_service_account.orchestrator.email
    dashboard    = google_service_account.dashboard.email
  }
}
