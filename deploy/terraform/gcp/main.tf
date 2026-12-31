# O Pipedeck no GKE: rede, cluster Autopilot, Cloud SQL e registro de imagens.
#
#   terraform init && terraform apply -var project=meu-projeto -var region=southamerica-east1
#
# O estado do Terraform guarda a senha do banco. Use um backend cifrado, como o Cloud Storage.

terraform {
  required_version = ">= 1.7"
  required_providers {
    google = { source = "hashicorp/google", version = "~> 8.12" }
    random = { source = "hashicorp/random", version = "~> 3.9" }
  }
}

variable "project" {
  type = string
}

variable "region" {
  type = string
}

variable "name" {
  type    = string
  default = "pipedeck"
}

variable "database_tier" {
  type    = string
  default = "db-g1-small"
}

variable "high_availability" {
  description = "Um Cloud SQL com réplica em outra zona. Custa mais."
  type        = bool
  default     = false
}

provider "google" {
  project = var.project
  region  = var.region
}

module "base" {
  source            = "../modules/gcp-base"
  name              = var.name
  region            = var.region
  database_tier     = var.database_tier
  high_availability = var.high_availability
}

resource "google_project_service" "api" {
  for_each           = toset(["artifactregistry", "container"])
  service            = "${each.key}.googleapis.com"
  disable_on_destroy = false
}

resource "google_service_account" "nodes" {
  account_id   = "${var.name}-nodes"
  display_name = "Nós do Pipedeck"
}

resource "google_project_iam_member" "nodes" {
  for_each = toset(["roles/artifactregistry.reader", "roles/container.defaultNodeServiceAccount"])
  project  = var.project
  role     = each.key
  member   = "serviceAccount:${google_service_account.nodes.email}"
}

resource "google_container_cluster" "main" {
  name             = var.name
  location         = var.region
  enable_autopilot = true
  network          = module.base.network
  subnetwork       = module.base.subnetwork

  ip_allocation_policy {}
  private_cluster_config { enable_private_nodes = true }
  cluster_autoscaling {
    auto_provisioning_defaults { service_account = google_service_account.nodes.email }
  }

  depends_on = [google_project_service.api, google_project_iam_member.nodes]
}

resource "google_artifact_registry_repository" "images" {
  repository_id = var.name
  location      = var.region
  format        = "DOCKER"
  depends_on    = [google_project_service.api]
}

locals {
  registry = "${var.region}-docker.pkg.dev/${var.project}/${google_artifact_registry_repository.images.repository_id}"
}

output "registry" {
  value = local.registry
}

output "database_url" {
  value     = module.base.database_url
  sensitive = true
}

output "next_steps" {
  value = <<-EOT
    gcloud container clusters get-credentials ${google_container_cluster.main.name} --region ${var.region} --project ${var.project}
    gcloud auth configure-docker ${var.region}-docker.pkg.dev
    make publish CLOUD=gcp TAG=v1
    make deploy CLOUD=gcp TAG=v1 KUBE_CONTEXT=gke_${var.project}_${var.region}_${google_container_cluster.main.name}
  EOT
}
