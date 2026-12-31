# A rede e o banco de estado, iguais no EKS e no ECS.

terraform {
  required_version = ">= 1.7"
  required_providers {
    aws    = { source = "hashicorp/aws", version = "~> 6.75" }
    random = { source = "hashicorp/random", version = "~> 3.9" }
  }
}

variable "name" {
  type = string
}

variable "database_class" {
  type = string
}

variable "high_availability" {
  type = bool
}

data "aws_availability_zones" "available" {
  filter {
    name   = "opt-in-status"
    values = ["opt-in-not-required"]
  }
}

module "vpc" {
  source  = "terraform-aws-modules/vpc/aws"
  version = "~> 6.9"

  name             = var.name
  cidr             = "10.40.0.0/16"
  azs              = slice(data.aws_availability_zones.available.names, 0, 3)
  private_subnets  = ["10.40.0.0/19", "10.40.32.0/19", "10.40.64.0/19"]
  public_subnets   = ["10.40.96.0/22", "10.40.100.0/22", "10.40.104.0/22"]
  database_subnets = ["10.40.112.0/24", "10.40.113.0/24", "10.40.114.0/24"]

  enable_nat_gateway = true
  single_nat_gateway = !var.high_availability

  # O EKS acha as sub-redes do balanceador por estas marcas.
  public_subnet_tags  = { "kubernetes.io/role/elb" = "1" }
  private_subnet_tags = { "kubernetes.io/role/internal-elb" = "1" }
}

resource "random_password" "database" {
  length  = 32
  special = false # a senha vai dentro de uma URL
}

resource "aws_security_group" "database" {
  name        = "${var.name}-database"
  description = "Postgres do Pipedeck"
  vpc_id      = module.vpc.vpc_id

  ingress {
    description = "Postgres a partir das redes privadas"
    from_port   = 5432
    to_port     = 5432
    protocol    = "tcp"
    cidr_blocks = module.vpc.private_subnets_cidr_blocks
  }
}

resource "aws_db_instance" "state" {
  identifier     = var.name
  engine         = "postgres"
  engine_version = "17"
  instance_class = var.database_class
  multi_az       = var.high_availability

  allocated_storage     = 20
  max_allocated_storage = 100
  storage_type          = "gp3"
  storage_encrypted     = true

  db_name                = "pipedeck"
  username               = "pipedeck"
  password               = random_password.database.result
  db_subnet_group_name   = module.vpc.database_subnet_group_name
  vpc_security_group_ids = [aws_security_group.database.id]
  publicly_accessible    = false

  backup_retention_period   = 7
  deletion_protection       = true
  final_snapshot_identifier = "${var.name}-final"
}

output "vpc_id" {
  value = module.vpc.vpc_id
}

output "vpc_cidr" {
  value = module.vpc.vpc_cidr_block
}

output "private_subnets" {
  value = module.vpc.private_subnets
}

output "public_subnets" {
  value = module.vpc.public_subnets
}

output "database" {
  description = "O que os testes conferem no banco."
  value = {
    encrypted = aws_db_instance.state.storage_encrypted
    protected = aws_db_instance.state.deletion_protection
    public    = aws_db_instance.state.publicly_accessible
  }
}

output "database_url" {
  value     = "postgres://pipedeck:${random_password.database.result}@${aws_db_instance.state.endpoint}/pipedeck?sslmode=require"
  sensitive = true
}
