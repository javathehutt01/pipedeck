# O Pipedeck no Cloud Run, sem Kubernetes: rede, Cloud SQL, um serviço para o servidor e um grupo de workers.
#
#   terraform init && terraform apply -var project=meu-projeto -var region=southamerica-east1 -var image=REGISTRO/pipedeck:2.0.0
#
# O estado do Terraform guarda a senha do banco e a chave mestra. Use um backend cifrado, como o Cloud Storage.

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

variable "image" {
  description = "Imagem com a versão, no Artifact Registry ou no Docker Hub. O Cloud Run não lê o GHCR sem um repositório remoto."
  type        = string

  validation {
    condition     = can(regex("(:[^/:]+|@sha256:[0-9a-f]{64})$", var.image)) && !endswith(var.image, ":latest")
    error_message = "Escolha uma versão, e não latest."
  }
}

variable "public" {
  description = "Abre a tela para a internet, só com o login do Pipedeck. Desligado, o Google também pede uma identidade."
  type        = bool
  default     = false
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

variable "workers" {
  description = "Workers no ar. O grupo não tem escala automática."
  type        = number
  default     = 2
}

variable "worker_size" {
  type    = object({ cpu = string, memory = string })
  default = { cpu = "1", memory = "2Gi" }
}

variable "roles" {
  description = "Papéis no projeto para os conectores, como roles/bigquery.jobUser."
  type        = set(string)
  default     = []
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
  for_each           = toset(["run", "secretmanager"])
  service            = "${each.key}.googleapis.com"
  disable_on_destroy = false
}

resource "google_service_account" "app" {
  account_id   = var.name
  display_name = "Pipedeck"
}

resource "google_project_iam_member" "app" {
  for_each = var.roles
  project  = var.project
  role     = each.key
  member   = "serviceAccount:${google_service_account.app.email}"
}

# ---------------------------------------------------------------- segredos

resource "random_bytes" "master_key" {
  length = 32

  # Outra chave deixaria todas as credenciais guardadas sem leitura.
  lifecycle { prevent_destroy = true }
}

resource "random_password" "admin" {
  length  = 24
  special = false
}

locals {
  # Os nomes não são segredo e servem de chave. Os valores ficam só no Secret Manager.
  secrets = {
    PIPEDECK_DATABASE_URL   = module.base.database_url
    PIPEDECK_MASTER_KEY     = random_bytes.master_key.base64
    PIPEDECK_ADMIN_PASSWORD = random_password.admin.result
  }
  secret_names = toset(["PIPEDECK_DATABASE_URL", "PIPEDECK_MASTER_KEY", "PIPEDECK_ADMIN_PASSWORD"])
}

resource "google_secret_manager_secret" "app" {
  for_each  = local.secret_names
  secret_id = "${var.name}-${lower(replace(trimprefix(each.key, "PIPEDECK_"), "_", "-"))}"
  replication {
    auto {}
  }
  depends_on = [google_project_service.api]
}

resource "google_secret_manager_secret_version" "app" {
  for_each    = local.secret_names
  secret      = google_secret_manager_secret.app[each.key].id
  secret_data = local.secrets[each.key]
}

resource "google_secret_manager_secret_iam_member" "app" {
  for_each  = local.secret_names
  secret_id = google_secret_manager_secret.app[each.key].id
  role      = "roles/secretmanager.secretAccessor"
  member    = "serviceAccount:${google_service_account.app.email}"
}

# ---------------------------------------------------------------- programas

resource "google_cloud_run_v2_service" "server" {
  name                 = var.name
  location             = var.region
  deletion_protection  = false # o estado mora no Cloud SQL, que tem a proteção
  invoker_iam_disabled = var.public

  template {
    service_account = google_service_account.app.email
    # A tela recebe os eventos por uma resposta que fica aberta. Este é o maior prazo do Cloud Run.
    timeout                          = "3600s"
    max_instance_request_concurrency = 200

    scaling {
      # A agenda e a supervisão rodam no servidor. Sem uma instância no ar, nenhuma carga começaria.
      min_instance_count = 1
      max_instance_count = 3
    }
    vpc_access {
      network_interfaces {
        network    = module.base.network
        subnetwork = module.base.subnetwork
      }
      egress = "PRIVATE_RANGES_ONLY"
    }

    containers {
      image = var.image
      args  = ["server"]
      ports { container_port = 8090 }

      resources {
        limits = { cpu = "1", memory = "1Gi" }
        # A CPU fica ligada entre os pedidos, pelo mesmo motivo da instância mínima.
        cpu_idle = false
      }

      env {
        name  = "PIPEDECK_ADMIN_LOGIN"
        value = "admin"
      }
      # Os pedidos chegam por um proxy local do Cloud Run, que informa o endereço de quem pede.
      env {
        name  = "PIPEDECK_TRUSTED_PROXIES"
        value = "169.254.0.0/16"
      }
      dynamic "env" {
        for_each = local.secret_names
        content {
          name = env.key
          value_source {
            secret_key_ref {
              secret  = google_secret_manager_secret.app[env.key].secret_id
              version = google_secret_manager_secret_version.app[env.key].version
            }
          }
        }
      }

      startup_probe {
        http_get { path = "/healthz" }
        period_seconds    = 5
        failure_threshold = 24
      }
      liveness_probe {
        http_get { path = "/healthz" }
        period_seconds    = 15
        failure_threshold = 4
      }
    }
  }

  depends_on = [google_secret_manager_secret_iam_member.app]
}

resource "google_cloud_run_v2_worker_pool" "worker" {
  name                = "${var.name}-worker"
  location            = var.region
  deletion_protection = false

  scaling {
    manual_instance_count = var.workers
  }

  template {
    service_account = google_service_account.app.email
    vpc_access {
      network_interfaces {
        network    = module.base.network
        subnetwork = module.base.subnetwork
      }
      egress = "PRIVATE_RANGES_ONLY"
    }

    containers {
      image = var.image
      args  = ["worker"]
      resources { limits = { cpu = var.worker_size.cpu, memory = var.worker_size.memory } }

      dynamic "env" {
        for_each = local.secret_names
        content {
          name = env.key
          value_source {
            secret_key_ref {
              secret  = google_secret_manager_secret.app[env.key].secret_id
              version = google_secret_manager_secret_version.app[env.key].version
            }
          }
        }
      }
    }
  }

  depends_on = [google_secret_manager_secret_iam_member.app]
}

output "url" {
  description = "O endereço da tela. Sem public, abra por: gcloud run services proxy"
  value       = google_cloud_run_v2_service.server.uri
}

output "admin_password" {
  description = "A senha da conta admin. Troque no primeiro acesso."
  value       = random_password.admin.result
  sensitive   = true
}

output "master_key" {
  description = "Guarde uma cópia em um cofre. Sem ela, ninguém abre as credenciais dos conectores."
  value       = random_bytes.master_key.base64
  sensitive   = true
}
