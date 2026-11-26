mock_provider "google" {}
variables {
  project_id      = "synthetic-phase7"
  project_number  = "123456789"
  region          = "europe-west8"
  name_prefix     = "synthetic-hitl"
  worker_url      = "https://worker.synthetic"
  reconciler_url  = "https://reconciler.synthetic"
  frontend_origin = "https://frontend.synthetic"
  runtime_emails = {
    api        = "api@synthetic-phase7.iam.gserviceaccount.com"
    worker     = "worker@synthetic-phase7.iam.gserviceaccount.com"
    reconciler = "reconciler@synthetic-phase7.iam.gserviceaccount.com"
  }
  delivery_email              = "delivery@synthetic-phase7.iam.gserviceaccount.com"
  delivery_subject            = "123"
  scheduler_email             = "scheduler@synthetic-phase7.iam.gserviceaccount.com"
  scheduler_subject           = "456"
  migration_email             = "migration@synthetic-phase7.iam.gserviceaccount.com"
  image                       = "example.invalid/mfi@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
  api_image                   = "example.invalid/vam@sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
  api_role                    = "vam-api"
  api_request_timeout_seconds = 600
  max_instances               = 2
  cloud_sql_connection        = "synthetic-phase7:europe-west8:dedicated-hitl"
  vpc_connector               = "projects/synthetic-phase7/locations/europe-west8/connectors/synthetic"
  postgres_schema             = "mfi_dedicated"
  runtime_dsn_secret          = "synthetic-runtime-dsn"
  migration_dsn_secret        = "synthetic-owner-dsn"
  seerist_secret              = "synthetic-seerist"
  secret_version              = "1"
  artifact_bucket             = "synthetic-dedicated-hitl"
  artifact_prefix             = "phase5/synthetic"
  vertex_project              = "synthetic-phase7"
  vertex_location             = "global"
  model_id                    = "gemini-3.1-pro-preview"
  reliefweb_appname           = "synthetic"
  api_invokers                = []
}
run "configuration_only" {
  command = plan
  assert {
    condition     = google_cloud_run_v2_service.role["worker"].template[0].timeout == "295s"
    error_message = "Worker request timeout drift."
  }
  assert {
    condition     = google_cloud_run_v2_service.role["worker"].template[0].max_instance_request_concurrency == 1
    error_message = "Worker must execute one request per process."
  }
  assert {
    condition     = google_cloud_scheduler_job.reconciler.paused
    error_message = "Scheduler must remain paused before acceptance."
  }
  assert {
    condition     = google_cloud_scheduler_job.reconciler.http_target[0].oidc_token[0].audience == var.reconciler_url
    error_message = "Distinct authenticated reconciler audience required."
  }
  assert {
    condition     = google_cloud_tasks_queue.execution.retry_config[0].max_attempts == 5
    error_message = "Bounded task retry policy required."
  }
  assert {
    condition     = length(google_cloud_run_v2_service_iam_member.api) == 0
    error_message = "No invented public API authorization."
  }
}

run "shared_standalone_api" {
  command = plan
  variables {
    access_policy = "public-shared-v1"
    api_role      = "api"
    api_invokers  = ["allUsers"]
  }
  assert {
    condition     = one([for env in google_cloud_run_v2_service.role["api"].template[0].containers[0].env : env.value if env.name == "MFI_ACCESS_POLICY"]) == "public-shared-v1"
    error_message = "Standalone API must use the selected shared policy."
  }
  assert {
    condition     = alltrue([for role in ["worker", "reconciler"] : one([for env in google_cloud_run_v2_service.role[role].template[0].containers[0].env : env.value if env.name == "MFI_ACCESS_POLICY"]) == "deny-all-v1"])
    error_message = "Public product policy must not be configured on machine roles."
  }
  assert {
    condition     = google_cloud_run_v2_service_iam_member.api["allUsers"].member == "allUsers" && google_cloud_run_v2_service_iam_member.delivery.member == "serviceAccount:${var.delivery_email}" && google_cloud_run_v2_service_iam_member.scheduler.member == "serviceAccount:${var.scheduler_email}"
    error_message = "Only the standalone API may receive public invocation."
  }
}

run "reject_public_vam_host" {
  command = plan
  variables {
    access_policy = "public-shared-v1"
    api_role      = "vam-api"
  }
  expect_failures = [google_cloud_run_v2_service.role]
}

run "reject_public_invoker_without_shared_policy" {
  command = plan
  variables {
    api_role     = "api"
    api_invokers = ["allUsers"]
  }
  expect_failures = [google_cloud_run_v2_service.role]
}

