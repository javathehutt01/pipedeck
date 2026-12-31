# Confere a ligação entre os recursos sem falar com o Google Cloud.
mock_provider "google" {}

variables {
  project = "exemplo"
  region  = "southamerica-east1"
  image   = "southamerica-east1-docker.pkg.dev/exemplo/pipedeck/pipedeck:2.0.0"
}

run "plan" {
  command = plan

  assert {
    condition     = !module.base.database.public && module.base.database.protected && module.base.database.tls == "ENCRYPTED_ONLY"
    error_message = "o banco de estado precisa ser privado, cifrado e protegido contra remoção"
  }
  assert {
    condition     = !google_cloud_run_v2_service.server.invoker_iam_disabled
    error_message = "a tela só abre para a internet quando a pessoa pede"
  }
  assert {
    condition     = google_cloud_run_v2_service.server.template[0].scaling[0].min_instance_count == 1 && !google_cloud_run_v2_service.server.template[0].containers[0].resources[0].cpu_idle
    error_message = "sem uma instância com CPU ligada, a agenda para"
  }
  assert {
    condition     = google_cloud_run_v2_worker_pool.worker.template[0].containers[0].args[0] == "worker"
    error_message = "o worker precisa rodar o comando worker"
  }
  assert {
    condition     = alltrue([for e in google_cloud_run_v2_service.server.template[0].containers[0].env : e.value == null || e.value == "" || contains(["PIPEDECK_ADMIN_LOGIN", "PIPEDECK_TRUSTED_PROXIES"], e.name)])
    error_message = "um segredo não pode aparecer como texto no serviço"
  }
}

run "sem_latest" {
  command = plan
  variables { image = "exemplo/pipedeck:latest" }
  expect_failures = [var.image]
}
