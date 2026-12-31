# A rede e o banco de estado, iguais no GKE e no Cloud Run.

terraform {
  required_version = ">= 1.7"
  required_providers {
    google = { source = "hashicorp/google", version = "~> 8.12" }
    random = { source = "hashicorp/random", version = "~> 3.9" }
  }
}

variable "name" {
  type = string
}

variable "region" {
  type = string
}

variable "database_tier" {
  type = string
}

variable "high_availability" {
  type = bool
}

resource "google_project_service" "api" {
  for_each           = toset(["compute", "servicenetworking", "sqladmin"])
  service            = "${each.key}.googleapis.com"
  disable_on_destroy = false
}

resource "google_compute_network" "main" {
  name                    = var.name
  auto_create_subnetworks = false
  depends_on              = [google_project_service.api]
}

resource "google_compute_subnetwork" "main" {
  name                     = var.name
  network                  = google_compute_network.main.id
  region                   = var.region
  ip_cidr_range            = "10.40.0.0/20"
  private_ip_google_access = true
}

# Os programas não têm IP público. Eles saem para a internet pelo NAT.
resource "google_compute_router" "main" {
  name    = var.name
  network = google_compute_network.main.id
  region  = var.region
}

resource "google_compute_router_nat" "main" {
  name                               = var.name
  router                             = google_compute_router.main.name
  region                             = var.region
  nat_ip_allocate_option             = "AUTO_ONLY"
  source_subnetwork_ip_ranges_to_nat = "ALL_SUBNETWORKS_ALL_IP_RANGES"
}

# O Cloud SQL só tem IP privado, dentro desta faixa.
resource "google_compute_global_address" "database" {
  name          = "${var.name}-database"
  network       = google_compute_network.main.id
  purpose       = "VPC_PEERING"
  address_type  = "INTERNAL"
  prefix_length = 20
}

resource "google_service_networking_connection" "database" {
  network                 = google_compute_network.main.id
  service                 = "servicenetworking.googleapis.com"
  reserved_peering_ranges = [google_compute_global_address.database.name]
}

resource "random_password" "database" {
  length  = 32
  special = false # a senha vai dentro de uma URL
}

resource "google_sql_database_instance" "state" {
  name                = var.name
  region              = var.region
  database_version    = "POSTGRES_17"
  deletion_protection = true

  settings {
    edition           = "ENTERPRISE"
    tier              = var.database_tier
    availability_type = var.high_availability ? "REGIONAL" : "ZONAL"

    ip_configuration {
      ipv4_enabled    = false
      private_network = google_compute_network.main.id
      ssl_mode        = "ENCRYPTED_ONLY"
    }
    backup_configuration {
      enabled                        = true
      point_in_time_recovery_enabled = true
    }
  }

  depends_on = [google_service_networking_connection.database]
}

resource "google_sql_database" "state" {
  name     = "pipedeck"
  instance = google_sql_database_instance.state.name
}

resource "google_sql_user" "state" {
  name     = "pipedeck"
  instance = google_sql_database_instance.state.name
  password = random_password.database.result
}

output "network" {
  value = google_compute_network.main.id
}

output "subnetwork" {
  value = google_compute_subnetwork.main.id
}

output "database" {
  description = "O que os testes conferem no banco."
  value = {
    public    = google_sql_database_instance.state.settings[0].ip_configuration[0].ipv4_enabled
    tls       = google_sql_database_instance.state.settings[0].ip_configuration[0].ssl_mode
    protected = google_sql_database_instance.state.deletion_protection
  }
}

output "database_url" {
  value      = "postgres://pipedeck:${random_password.database.result}@${google_sql_database_instance.state.private_ip_address}:5432/pipedeck?sslmode=require"
  sensitive  = true
  depends_on = [google_sql_database.state, google_sql_user.state]
}
