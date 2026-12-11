# DECLARATIVE ONLY. Validate offline with mock provider tests before authorized rollout.
locals {
  roles = toset(["api", "worker", "reconciler"])
  common_environment = {
    SO_ENABLED             = "true"
    SO_POSTGRES_SCHEMA     = var.postgres_schema
    SO_TASKS_PROJECT       = var.project_id
    SO_TASKS_REGION        = var.region
    SO_TASKS_QUEUE         = "${var.name_prefix}-execution"
    SO_WORKER_URL          = "${var.worker_url}/execute"
    SO_WORKER_AUDIENCE     = var.worker_url
    SO_WORKER_EMAIL        = var.delivery_email
    SO_WORKER_SUBJECT      = var.delivery_subject
    SO_RECONCILER_EMAIL    = var.scheduler_email
    SO_RECONCILER_SUBJECT  = var.scheduler_subject
    SO_RECONCILER_AUDIENCE = var.reconciler_url
    SO_ARTIFACT_BUCKET     = var.artifact_bucket
    SO_ARTIFACT_PREFIX     = var.artifact_prefix
    FRONTEND_ORIGIN        = var.frontend_origin
    SO_CREDENTIAL_PROVIDER = "cloud-run-metadata"
    SO_RUNTIME_PROJECT     = var.project_id
    SO_MODEL_PROVIDER      = var.model_provider
    VERTEX_PROJECT_ID      = var.vertex_project
    VERTEX_LOCATION        = var.vertex_location
    SO_MODEL               = var.model_id
    GEMINI_MODEL           = var.model_id
  }
  # Seasonal Outlook uses source_policy=None: no external article or price-cache secrets.
  secret_environment = {
    SO_POSTGRES_DSN = var.runtime_dsn_secret
  }
  migration_environment = var.runtime_db_user != "" ? {
    SO_POSTGRES_SCHEMA = var.postgres_schema
    SO_RUNTIME_DB_USER = var.runtime_db_user
  } : {
    SO_POSTGRES_SCHEMA = var.postgres_schema
  }
}

resource "google_cloud_run_v2_service" "role" {
  for_each            = local.roles
  project             = var.project_id
  location            = var.region
  name                = "${var.name_prefix}-${each.key}"
  deletion_protection = true
  ingress             = "INGRESS_TRAFFIC_ALL"
  template {
    service_account       = var.runtime_emails[each.key]
    execution_environment = "EXECUTION_ENVIRONMENT_GEN2"
    timeout = (
      each.key == "api"
      ? "${var.api_request_timeout_seconds}s"
      : each.key == "worker"
      ? "1785s"
      : "300s"
    )
    max_instance_request_concurrency = each.key == "api" ? 8 : 1
    scaling {
      min_instance_count = 0
      max_instance_count = var.max_instances
    }
    dynamic "vpc_access" {
      for_each = var.vpc_connector != "" ? [var.vpc_connector] : []
      content {
        connector = vpc_access.value
        egress    = "PRIVATE_RANGES_ONLY"
      }
    }
    volumes {
      name = "cloudsql"
      cloud_sql_instance { instances = [var.cloud_sql_connection] }
    }
    containers {
      image = each.key == "api" ? var.api_image : var.image
      args = (
        each.key == "api" && var.api_role == "vam-api"
        ? ["vam-api"]
        : [each.key == "api" ? var.api_role : each.key, "--service", "seasonal_outlook"]
      )
      ports { container_port = 8080 }
      resources {
        limits = (
          each.key == "reconciler"
          ? { cpu = "1", memory = "2Gi" }
          : { cpu = "2", memory = "4Gi" }
        )
        cpu_idle = true
      }
      volume_mounts {
        name       = "cloudsql"
        mount_path = "/cloudsql"
      }
      dynamic "env" {
        for_each = merge(local.common_environment, {
          SO_RUNTIME_EMAIL = var.runtime_emails[each.key]
          SO_ACCESS_POLICY = each.key == "api" ? var.access_policy : "deny-all-v1"
        })
        content {
          name  = env.key
          value = env.value
        }
      }
      dynamic "env" {
        for_each = local.secret_environment
        content {
          name = env.key
          value_source {
            secret_key_ref {
              secret  = env.value
              version = var.secret_version
            }
          }
        }
      }
      startup_probe {
        tcp_socket { port = 8080 }
        period_seconds    = 5
        timeout_seconds   = 1
        failure_threshold = 24
      }
      # No HTTP liveness: the synchronous multimodal worker's event loop is busy during graphs.
      # The supervisor terminates its process group within 9s of SIGTERM.
    }
  }
  lifecycle {
    prevent_destroy = true
    precondition {
      condition     = var.access_policy != "public-shared-v1" || var.api_role == "api"
      error_message = "Public shared testing requires a standalone Seasonal Outlook API, not the operational VAM host."
    }
    precondition {
      condition     = !contains(var.api_invokers, "allUsers") || (var.access_policy == "public-shared-v1" && var.api_role == "api")
      error_message = "Public invocation requires the explicit shared policy on the standalone API."
    }
    precondition {
      condition     = !contains(var.api_invokers, "allAuthenticatedUsers")
      error_message = "allAuthenticatedUsers is not an approved product audience."
    }
    precondition {
      condition     = alltrue([for image in [var.image, var.api_image] : can(regex("@sha256:[a-f0-9]{64}$", image))])
      error_message = "Image references must use immutable registry digests."
    }
    precondition {
      condition     = length(toset(concat(values(var.runtime_emails), [var.migration_email, var.delivery_email, var.scheduler_email]))) == 6
      error_message = "Separate API, worker, reconciler, migration, delivery and scheduler identities required."
    }
  }
}

resource "google_cloud_tasks_queue" "execution" {
  project  = var.project_id
  location = var.region
  name     = "${var.name_prefix}-execution"
  rate_limits {
    max_dispatches_per_second = 2
    max_concurrent_dispatches = 2
  }
  retry_config {
    max_attempts       = 5
    max_retry_duration = "7200s"
    min_backoff        = "1s"
    max_backoff        = "60s"
    max_doublings      = 6
  }
  # Tasks carry explicit dispatchDeadline=1800s, target URL, and OIDC token.
  lifecycle { prevent_destroy = true }
}

resource "google_cloud_scheduler_job" "reconciler" {
  project          = var.project_id
  region           = var.region
  name             = "${var.name_prefix}-reconcile"
  schedule         = "* * * * *"
  time_zone        = "Etc/UTC"
  attempt_deadline = "300s"
  paused           = true
  http_target {
    uri         = "${var.reconciler_url}/reconcile"
    http_method = "POST"
    body        = base64encode("{\"version\":1}")
    headers     = { "Content-Type" = "application/json" }
    oidc_token {
      service_account_email = var.scheduler_email
      audience              = var.reconciler_url
    }
  }
  retry_config {
    retry_count          = 3
    min_backoff_duration = "5s"
    max_backoff_duration = "60s"
    max_doublings        = 3
  }
}

resource "google_cloud_run_v2_job" "migration" {
  project             = var.project_id
  location            = var.region
  name                = "${var.name_prefix}-migration"
  deletion_protection = true
  template {
    task_count  = 1
    parallelism = 1
    template {
      service_account = var.migration_email
      timeout         = "600s"
      max_retries     = 0
      volumes {
        name = "cloudsql"
        cloud_sql_instance { instances = [var.cloud_sql_connection] }
      }
      dynamic "vpc_access" {
        for_each = var.vpc_connector != "" ? [var.vpc_connector] : []
        content {
          connector = vpc_access.value
          egress    = "PRIVATE_RANGES_ONLY"
        }
      }
      containers {
        image = var.image
        args  = ["migrate", "--service", "seasonal_outlook"]
        dynamic "env" {
          for_each = local.migration_environment
          content {
            name  = env.key
            value = env.value
          }
        }
        env {
          name = "SO_MIGRATION_DSN"
          value_source {
            secret_key_ref {
              secret  = var.migration_dsn_secret
              version = var.secret_version
            }
          }
        }
        volume_mounts {
          name       = "cloudsql"
          mount_path = "/cloudsql"
        }
      }
    }
  }
  lifecycle { prevent_destroy = true }
}
