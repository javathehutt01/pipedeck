# O Pipedeck no EKS: rede, cluster, RDS e registro de imagens.
#
#   terraform init && terraform apply -var region=sa-east-1
#
# O estado do Terraform guarda a senha do banco. Use um backend cifrado, como o S3.

terraform {
  required_version = ">= 1.7"
  required_providers {
    aws    = { source = "hashicorp/aws", version = "~> 6.75" }
    random = { source = "hashicorp/random", version = "~> 3.9" }
  }
}

variable "region" {
  type = string
}

variable "name" {
  type    = string
  default = "pipedeck"
}

variable "kubernetes_version" {
  type    = string
  default = "1.35"
}

variable "database_class" {
  type    = string
  default = "db.t4g.micro"
}

variable "high_availability" {
  description = "Um NAT por zona e um RDS com réplica em outra zona. Custa mais."
  type        = bool
  default     = false
}

provider "aws" {
  region = var.region
  default_tags { tags = { app = var.name } }
}

module "base" {
  source            = "../modules/aws-base"
  name              = var.name
  database_class    = var.database_class
  high_availability = var.high_availability
}

# No Auto Mode, a AWS cuida dos nós, dos discos e do balanceador.
module "eks" {
  source  = "terraform-aws-modules/eks/aws"
  version = "~> 21.31"

  name                                     = var.name
  kubernetes_version                       = var.kubernetes_version
  endpoint_public_access                   = true
  enable_cluster_creator_admin_permissions = true
  compute_config                           = { enabled = true, node_pools = ["general-purpose", "system"] }

  vpc_id     = module.base.vpc_id
  subnet_ids = module.base.private_subnets
}

resource "aws_ecr_repository" "image" {
  name                 = var.name
  image_tag_mutability = "IMMUTABLE"
  image_scanning_configuration { scan_on_push = true }
}

locals {
  registry = split("/", aws_ecr_repository.image.repository_url)[0]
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
    aws eks update-kubeconfig --region ${var.region} --name ${module.eks.cluster_name} --alias ${var.name}
    aws ecr get-login-password --region ${var.region} | docker login --username AWS --password-stdin ${local.registry}
    make publish CLOUD=aws TAG=v1
    make deploy CLOUD=aws TAG=v1 KUBE_CONTEXT=${var.name}
  EOT
}
