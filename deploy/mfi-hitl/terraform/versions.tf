terraform {
  required_version = "= 1.9.8"
  required_providers {
    google = {
      source  = "hashicorp/google"
      version = "= 6.49.3"
    }
  }
}
# No remote backend. init -backend=false only during phase 7.
provider "google" {
  project = var.project_id
  region  = var.region
}

