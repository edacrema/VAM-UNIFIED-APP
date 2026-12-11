# Explicit least-privilege IAM bindings for Seasonal Outlook HITL 2.0 roles.
resource "google_cloud_run_v2_service_iam_member" "delivery" {
  project  = var.project_id
  location = var.region
  name     = google_cloud_run_v2_service.role["worker"].name
  role     = "roles/run.invoker"
  member   = "serviceAccount:${var.delivery_email}"
}
resource "google_cloud_run_v2_service_iam_member" "scheduler" {
  project  = var.project_id
  location = var.region
  name     = google_cloud_run_v2_service.role["reconciler"].name
  role     = "roles/run.invoker"
  member   = "serviceAccount:${var.scheduler_email}"
}
resource "google_cloud_run_v2_service_iam_member" "api" {
  for_each = var.api_invokers
  project  = var.project_id
  location = var.region
  name     = google_cloud_run_v2_service.role["api"].name
  role     = "roles/run.invoker"
  member   = each.value
}
resource "google_cloud_tasks_queue_iam_member" "enqueue" {
  project  = var.project_id
  location = var.region
  name     = google_cloud_tasks_queue.execution.name
  role     = "roles/cloudtasks.enqueuer"
  member   = "serviceAccount:${var.runtime_emails["reconciler"]}"
}
resource "google_service_account_iam_member" "delivery_act_as" {
  service_account_id = "projects/${var.project_id}/serviceAccounts/${var.delivery_email}"
  role               = "roles/iam.serviceAccountUser"
  member             = "serviceAccount:${var.runtime_emails["reconciler"]}"
}
resource "google_service_account_iam_member" "delivery_token" {
  service_account_id = "projects/${var.project_id}/serviceAccounts/${var.delivery_email}"
  role               = "roles/iam.serviceAccountTokenCreator"
  member             = "serviceAccount:service-${var.project_number}@gcp-sa-cloudtasks.iam.gserviceaccount.com"
}
resource "google_project_iam_member" "sql" {
  for_each = toset(concat(values(var.runtime_emails), [var.migration_email]))
  project  = var.project_id
  role     = "roles/cloudsql.client"
  member   = "serviceAccount:${each.value}"
}
resource "google_project_iam_member" "vertex" {
  project = var.vertex_project
  role    = "roles/aiplatform.user"
  member  = "serviceAccount:${var.runtime_emails["worker"]}"
}
resource "google_storage_bucket_iam_member" "reader" {
  # Reconciler recovery opens repository transactions, which verify the
  # referenced object manifest before acquiring the SQL writer lock.
  for_each = toset(values(var.runtime_emails))
  bucket   = var.artifact_bucket
  role     = "roles/storage.objectViewer"
  member   = "serviceAccount:${each.value}"
}
resource "google_storage_bucket_iam_member" "creator" {
  for_each = toset([var.runtime_emails["api"], var.runtime_emails["worker"]])
  bucket   = var.artifact_bucket
  role     = "roles/storage.objectCreator"
  member   = "serviceAccount:${each.value}"
}
resource "google_secret_manager_secret_iam_member" "runtime" {
  for_each = {
    for pair in setproduct(local.roles, toset(values(local.secret_environment))) :
    "${pair[0]}:${pair[1]}" => pair
  }
  project   = var.project_id
  secret_id = each.value[1]
  role      = "roles/secretmanager.secretAccessor"
  member    = "serviceAccount:${var.runtime_emails[each.value[0]]}"
}
resource "google_secret_manager_secret_iam_member" "migration" {
  project   = var.project_id
  secret_id = var.migration_dsn_secret
  role      = "roles/secretmanager.secretAccessor"
  member    = "serviceAccount:${var.migration_email}"
}
