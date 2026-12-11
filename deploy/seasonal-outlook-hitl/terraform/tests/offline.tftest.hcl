mock_provider "google" {}
variables {
  project_id      = "synthetic-so-hitl"
  project_number  = "123456789"
  region          = "europe-west3"
  name_prefix     = "synthetic-so-hitl"
  worker_url      = "https://so-worker.synthetic"
  reconciler_url  = "https://so-reconciler.synthetic"
  frontend_origin = "https://frontend.synthetic"
  runtime_emails = {
    api        = "so-api@synthetic-so-hitl.iam.gserviceaccount.com"
    worker     = "so-worker@synthetic-so-hitl.iam.gserviceaccount.com"
    reconciler = "so-reconciler@synthetic-so-hitl.iam.gserviceaccount.com"
  }
  delivery_email              = "so-delivery@synthetic-so-hitl.iam.gserviceaccount.com"
  delivery_subject            = "123"
  scheduler_email             = "so-scheduler@synthetic-so-hitl.iam.gserviceaccount.com"
  scheduler_subject           = "456"
  migration_email             = "so-migration@synthetic-so-hitl.iam.gserviceaccount.com"
  image                       = "example.invalid/so@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
  api_image                   = "example.invalid/vam@sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
  api_role                    = "vam-api"
  api_request_timeout_seconds = 600
  max_instances               = 2
  cloud_sql_connection        = "synthetic-so-hitl:europe-west3:dedicated-hitl"
  vpc_connector               = "projects/synthetic-so-hitl/locations/europe-west3/connectors/synthetic"
  postgres_schema             = "so_dedicated"
  runtime_db_user             = "so_runtime"
  runtime_dsn_secret          = "synthetic-so-runtime-dsn"
  migration_dsn_secret        = "synthetic-so-owner-dsn"
  secret_version              = "1"
  artifact_bucket             = "synthetic-dedicated-hitl"
  artifact_prefix             = "seasonal-outlook/prod"
  vertex_project              = "synthetic-so-hitl"
  vertex_location             = "global"
  model_id                    = "gemini-3.1-pro-preview"
  api_invokers                = []
}

run "configuration_only" {
  command = plan
  assert {
    condition     = google_cloud_run_v2_service.role["worker"].template[0].timeout == "1785s"
    error_message = "Worker request timeout must match 30-minute envelope (1785s)."
  }
  assert {
    condition     = google_cloud_run_v2_service.role["reconciler"].template[0].timeout == "300s"
    error_message = "Reconciler request timeout must be 300s."
  }
  assert {
    condition     = google_cloud_run_v2_service.role["worker"].template[0].containers[0].resources[0].limits["memory"] == "4Gi"
    error_message = "Worker must allocate 4Gi memory for multimodal maps and exports."
  }
  assert {
    condition     = google_cloud_run_v2_service.role["worker"].template[0].max_instance_request_concurrency == 1
    error_message = "Worker must execute one request per process."
  }
  assert {
    condition     = google_cloud_run_v2_service.role["reconciler"].template[0].max_instance_request_concurrency == 1
    error_message = "Reconciler must execute one request per process."
  }
  assert {
    condition     = google_cloud_run_v2_service.role["api"].template[0].containers[0].args == tolist(["vam-api"])
    error_message = "Unified VAM API role must receive vam-api entrypoint arg."
  }
  assert {
    condition     = google_cloud_run_v2_service.role["worker"].template[0].containers[0].args == tolist(["worker", "--service", "seasonal_outlook"])
    error_message = "Worker must target --service seasonal_outlook."
  }
  assert {
    condition     = google_cloud_run_v2_service.role["reconciler"].template[0].containers[0].args == tolist(["reconciler", "--service", "seasonal_outlook"])
    error_message = "Reconciler must target --service seasonal_outlook."
  }
  assert {
    condition     = google_cloud_run_v2_job.migration.template[0].template[0].containers[0].args == tolist(["migrate", "--service", "seasonal_outlook"])
    error_message = "Migration job must target --service seasonal_outlook."
  }
  assert {
    condition     = google_cloud_scheduler_job.reconciler.paused
    error_message = "Scheduler must remain paused before acceptance."
  }
  assert {
    condition     = google_cloud_scheduler_job.reconciler.attempt_deadline == "300s"
    error_message = "Scheduler attempt_deadline must be 300s."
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
    condition     = google_cloud_tasks_queue.execution.retry_config[0].max_retry_duration == "7200s"
    error_message = "Queue max_retry_duration must accommodate 30-minute task retries."
  }
  assert {
    condition     = length(google_cloud_run_v2_service_iam_member.api) == 0
    error_message = "No invented public API authorization."
  }
  assert {
    condition     = length(google_secret_manager_secret_iam_member.runtime) == 3
    error_message = "Expected 3 runtime roles x 1 runtime DSN secret only (no external article or price-cache secrets)."
  }
  assert {
    condition = !anytrue([
      for env in google_cloud_run_v2_service.role["worker"].template[0].containers[0].env :
      contains(["RELIEFWEB_APPNAME", "SEERIST_API_KEY", "PRICE_CACHE_DATABASE_URL", "WFP_V2_API_KEY", "WFP_V2_API_SECRET", "TE_API_KEY"], env.name)
    ])
    error_message = "Standalone Seasonal Outlook worker must not inject external article or price-cache credentials."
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
    condition     = google_cloud_run_v2_service.role["api"].template[0].containers[0].args == tolist(["api", "--service", "seasonal_outlook"])
    error_message = "Standalone API must pass --service seasonal_outlook."
  }
  assert {
    condition     = one([for env in google_cloud_run_v2_service.role["api"].template[0].containers[0].env : env.value if env.name == "SO_ACCESS_POLICY"]) == "public-shared-v1"
    error_message = "Standalone API must use the selected shared policy."
  }
  assert {
    condition     = alltrue([for role in ["worker", "reconciler"] : one([for env in google_cloud_run_v2_service.role[role].template[0].containers[0].env : env.value if env.name == "SO_ACCESS_POLICY"]) == "deny-all-v1"])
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

run "reject_all_authenticated_users" {
  command = plan
  variables {
    api_role     = "api"
    api_invokers = ["allAuthenticatedUsers"]
  }
  expect_failures = [google_cloud_run_v2_service.role]
}

run "reject_mutable_image_tag" {
  command = plan
  variables {
    image = "example.invalid/so:latest"
  }
  expect_failures = [google_cloud_run_v2_service.role]
}

run "reject_shared_service_accounts" {
  command = plan
  variables {
    migration_email = "so-worker@synthetic-so-hitl.iam.gserviceaccount.com"
  }
  expect_failures = [google_cloud_run_v2_service.role]
}

run "reject_non_so_schema" {
  command = plan
  variables {
    postgres_schema = "mb_dedicated"
  }
  expect_failures = [var.postgres_schema]
}
