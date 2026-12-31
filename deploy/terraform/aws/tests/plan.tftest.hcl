# Confere a ligação entre os recursos sem falar com a AWS.
mock_provider "aws" {
  mock_data "aws_availability_zones" {
    defaults = { names = ["sa-east-1a", "sa-east-1b", "sa-east-1c"] }
  }
}

override_module {
  target  = module.eks
  outputs = { cluster_name = "pipedeck" }
}

variables {
  region = "sa-east-1"
}

run "plan" {
  command = plan

  assert {
    condition     = module.base.database.encrypted && module.base.database.protected && !module.base.database.public
    error_message = "o banco de estado precisa ser cifrado, privado e protegido contra remoção"
  }
  assert {
    condition     = aws_ecr_repository.image.name == "pipedeck" && aws_ecr_repository.image.image_tag_mutability == "IMMUTABLE"
    error_message = "o registro precisa ter o nome que o make publish usa, com tags que não mudam"
  }
}
