# Confere a ligação entre os recursos sem falar com a AWS.
mock_provider "aws" {
  mock_data "aws_availability_zones" {
    defaults = { names = ["sa-east-1a", "sa-east-1b", "sa-east-1c"] }
  }
  mock_data "aws_iam_policy_document" {
    defaults = { json = "{}" }
  }
  mock_resource "aws_secretsmanager_secret" {
    defaults        = { arn = "arn:aws:secretsmanager:sa-east-1:123456789012:secret:pipedeck" }
    override_during = plan
  }
}

variables {
  region          = "sa-east-1"
  image_tag       = "2.0.0"
  certificate_arn = "arn:aws:acm:sa-east-1:123456789012:certificate/x"
}

run "plan" {
  command = plan

  assert {
    condition     = module.base.database.encrypted && module.base.database.protected && !module.base.database.public
    error_message = "o banco de estado precisa ser cifrado, privado e protegido contra remoção"
  }
  assert {
    condition     = length(aws_ecs_service.app["worker"].load_balancer) == 0 && length(aws_ecs_service.app["server"].load_balancer) == 1
    error_message = "só o servidor recebe conexões"
  }
  assert {
    condition     = jsondecode(aws_ecs_task_definition.app["worker"].container_definitions)[0].command[0] == "worker"
    error_message = "o worker precisa rodar o comando worker"
  }
  assert {
    condition     = alltrue([for part in ["server", "worker"] : jsondecode(aws_ecs_task_definition.app[part].container_definitions)[0].readonlyRootFilesystem])
    error_message = "o sistema de arquivos precisa ser só leitura"
  }
  assert {
    condition     = !anytrue([for e in jsondecode(aws_ecs_task_definition.app["server"].container_definitions)[0].environment : strcontains(e.name, "PASSWORD") || strcontains(e.name, "KEY") || strcontains(e.name, "URL")])
    error_message = "um segredo não pode aparecer na definição da tarefa"
  }
}

run "sem_latest" {
  command = plan
  variables { image_tag = "latest" }
  expect_failures = [var.image_tag]
}
