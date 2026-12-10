terraform {
  required_version = ">= 1.9.8"
  required_providers {
    google = {
      source  = "hashicorp/google"
      version = "= 6.49.3"
    }
  }
}
# No remote backend. Validate offline with `init -backend=false` and `terraform test`.
provider "google" {
  project = var.project_id
  region  = var.region
}
