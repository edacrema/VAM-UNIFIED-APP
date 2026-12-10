# All organizational resources are explicit existing references; no personal defaults.
variable "project_id" {
  type     = string
  nullable = false
}
variable "project_number" {
  type     = string
  nullable = false
}
variable "region" {
  type     = string
  nullable = false
}
variable "name_prefix" {
  type     = string
  nullable = false
}
variable "worker_url" {
  type     = string
  nullable = false
}
variable "reconciler_url" {
  type     = string
  nullable = false
}
variable "frontend_origin" {
  type     = string
  nullable = false
}
variable "runtime_emails" {
  type     = map(string)
  nullable = false
}
variable "delivery_email" {
  type     = string
  nullable = false
}
variable "delivery_subject" {
  type     = string
  nullable = false
}
variable "scheduler_email" {
  type     = string
  nullable = false
}
variable "scheduler_subject" {
  type     = string
  nullable = false
}
variable "migration_email" {
  type     = string
  nullable = false
}
variable "image" {
  type     = string
  nullable = false
}
variable "api_image" {
  type     = string
  nullable = false
}
variable "cloud_sql_connection" {
  type     = string
  nullable = false
}
variable "vpc_connector" {
  type     = string
  nullable = false
}
variable "postgres_schema" {
  type     = string
  nullable = false
  validation {
    condition     = can(regex("^mb_[a-z0-9_]{1,36}$", var.postgres_schema))
    error_message = "Market Bulletin requires a dedicated mb_* PostgreSQL schema."
  }
}
variable "runtime_db_user" {
  type     = string
  default  = ""
  nullable = false
}
variable "runtime_dsn_secret" {
  type     = string
  nullable = false
}
variable "migration_dsn_secret" {
  type     = string
  nullable = false
}
variable "seerist_secret" {
  type     = string
  nullable = false
}
variable "price_cache_dsn_secret" {
  type     = string
  nullable = false
}
variable "wfp_api_key_secret" {
  type     = string
  nullable = false
}
variable "wfp_api_secret_secret" {
  type     = string
  nullable = false
}
variable "te_api_key_secret" {
  type     = string
  default  = ""
  nullable = false
}
variable "secret_version" {
  type     = string
  nullable = false
}
variable "artifact_bucket" {
  type     = string
  nullable = false
}
variable "artifact_prefix" {
  type     = string
  nullable = false
}
variable "model_provider" {
  type     = string
  default  = "vertex_gemini"
  nullable = false
}
variable "vertex_project" {
  type     = string
  nullable = false
}
variable "vertex_location" {
  type     = string
  nullable = false
}
variable "model_id" {
  type     = string
  nullable = false
}
variable "reliefweb_appname" {
  type     = string
  nullable = false
}
variable "wfp_api_base_url" {
  type     = string
  default  = "https://gateway.api.wfp.org/vam-data-bridges/v2"
  nullable = false
}
variable "wfp_token_url" {
  type     = string
  default  = "https://login.microsoftonline.com/462ad9ae-d7d9-4206-b874-71b1e079776f/oauth2/v2.0/token"
  nullable = false
}
variable "wfp_api_scope" {
  type     = string
  default  = "api://wfp-api-mediation-service/.default"
  nullable = false
}
variable "api_invokers" {
  type     = set(string)
  nullable = false
}
variable "access_policy" {
  description = "Explicit product policy. Public shared access is for the standalone Market Bulletin test API only."
  type        = string
  default     = "deny-all-v1"
  nullable    = false
  validation {
    condition     = contains(["deny-all-v1", "public-shared-v1"], var.access_policy)
    error_message = "Select a reviewed Market Bulletin access policy."
  }
}
variable "api_role" {
  type    = string
  default = "api"
  validation {
    condition     = contains(["api", "vam-api"], var.api_role)
    error_message = "API role must select the corresponding pinned image."
  }
}
variable "max_instances" {
  type = number
  validation {
    condition     = var.max_instances >= 1 && var.max_instances <= 10
    error_message = "Explicit bounded instance count from 1 to 10 required."
  }
}
variable "api_request_timeout_seconds" {
  description = "Explicit host API timeout; preserve the chosen VAM host contract when api_role is vam-api."
  type        = number
  validation {
    condition     = var.api_request_timeout_seconds >= 1 && var.api_request_timeout_seconds <= 3600 && floor(var.api_request_timeout_seconds) == var.api_request_timeout_seconds
    error_message = "An explicit integral API timeout from 1 to 3600 seconds is required."
  }
}
