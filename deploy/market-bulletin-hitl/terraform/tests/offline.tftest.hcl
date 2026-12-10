mock_provider "google" {}
variables {
  project_id      = "synthetic-phase6"
  project_number  = "123456789"
  region          = "europe-west3"
  name_prefix     = "synthetic-mb-hitl"
  worker_url      = "https://mb-worker.synthetic"
  reconciler_url  = "https://mb-reconciler.synthetic"
  frontend_origin = "https://frontend.synthetic"
  runtime_emails = {
    api        = "mb-api@synthetic-phase6.iam.gserviceaccount.com"
    worker     = "mb-worker@synthetic-phase6.iam.gserviceaccount.com"
    reconciler = "mb-reconciler@synthetic-phase6.iam.gserviceaccount.com"
  }
  delivery_email              = "mb-delivery@synthetic-phase6.iam.gserviceaccount.com"
  delivery_subject            = "123"
  scheduler_email             = "mb-scheduler@synthetic-phase6.iam.gserviceaccount.com"
  scheduler_subject           = "456"
  migration_email             = "mb-migration@synthetic-phase6.iam.gserviceaccount.com"
  image                       = "example.invalid/mb@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
  api_image                   = "example.invalid/vam@sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
  api_role                    = "vam-api"
  api_request_timeout_seconds = 600
  max_instances               = 2
  cloud_sql_connection        = "synthetic-phase6:europe-west3:dedicated-hitl"
  vpc_connector               = "projects/synthetic-phase6/locations/europe-west3/connectors/synthetic"
  postgres_schema             = "mb_dedicated"
  runtime_db_user             = "mb_runtime"
  runtime_dsn_secret          = "synthetic-mb-runtime-dsn"
  migration_dsn_secret        = "synthetic-mb-owner-dsn"
  seerist_secret              = "synthetic-seerist"
  price_cache_dsn_secret      = "synthetic-price-cache-dsn"
  wfp_api_key_secret          = "synthetic-wfp-api-key"
  wfp_api_secret_secret       = "synthetic-wfp-api-secret"
  secret_version              = "1"
  artifact_bucket             = "synthetic-dedicated-hitl"
  artifact_prefix             = "market-bulletin/prod"
  vertex_project              = "synthetic-phase6"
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
    condition     = google_cloud_run_v2_service.role["reconciler"].template[0].timeout == "295s"
    error_message = "Reconciler request timeout drift."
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
    condition     = google_cloud_run_v2_service.role["worker"].template[0].containers[0].args == tolist(["worker", "--service", "market_bulletin"])
    error_message = "Worker must target --service market_bulletin."
  }
  assert {
    condition     = google_cloud_run_v2_service.role["reconciler"].template[0].containers[0].args == tolist(["reconciler", "--service", "market_bulletin"])
    error_message = "Reconciler must target --service market_bulletin."
  }
  assert {
    condition     = google_cloud_run_v2_job.migration.template[0].template[0].containers[0].args == tolist(["migrate", "--service", "market_bulletin"])
    error_message = "Migration job must target --service market_bulletin."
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
  assert {
    condition     = length(google_secret_manager_secret_iam_member.runtime) == 15
    error_message = "Expected 3 runtime roles x 5 base secrets when optional te_api_key_secret is unset."
  }
}

run "optional_te_secret_binding" {
  command = plan
  variables {
    te_api_key_secret = "synthetic-te-api-key"
  }
  assert {
    condition     = length(google_secret_manager_secret_iam_member.runtime) == 18
    error_message = "Expected 3 runtime roles x 6 secrets when te_api_key_secret is provided."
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
    condition     = google_cloud_run_v2_service.role["api"].template[0].containers[0].args == tolist(["api", "--service", "market_bulletin"])
    error_message = "Standalone API must pass --service market_bulletin."
  }
  assert {
    condition     = one([for env in google_cloud_run_v2_service.role["api"].template[0].containers[0].env : env.value if env.name == "MB_ACCESS_POLICY"]) == "public-shared-v1"
    error_message = "Standalone API must use the selected shared policy."
  }
  assert {
    condition     = alltrue([for role in ["worker", "reconciler"] : one([for env in google_cloud_run_v2_service.role[role].template[0].containers[0].env : env.value if env.name == "MB_ACCESS_POLICY"]) == "deny-all-v1"])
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
    image = "example.invalid/mb:latest"
  }
  expect_failures = [google_cloud_run_v2_service.role]
}

run "reject_shared_service_accounts" {
  command = plan
  variables {
    migration_email = "mb-worker@synthetic-phase6.iam.gserviceaccount.com"
  }
  expect_failures = [google_cloud_run_v2_service.role]
}

run "reject_non_mb_schema" {
  command = plan
  variables {
    postgres_schema = "price_cache"
  }
  expect_failures = [var.postgres_schema]
}
