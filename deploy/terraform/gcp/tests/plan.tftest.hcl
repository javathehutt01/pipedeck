# Confere a ligação entre os recursos sem falar com o Google Cloud.
mock_provider "google" {}

variables {
  project = "exemplo"
  region  = "southamerica-east1"
}

run "plan" {
  command = plan

  assert {
    condition     = !module.base.database.public && module.base.database.protected && module.base.database.tls == "ENCRYPTED_ONLY"
    error_message = "o banco de estado precisa ser privado, cifrado e protegido contra remoção"
  }
  assert {
    condition     = output.registry == "southamerica-east1-docker.pkg.dev/exemplo/pipedeck"
    error_message = "o registro não segue o formato do Artifact Registry"
  }
}
