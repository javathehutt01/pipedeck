# O Pipedeck no ECS Fargate, sem Kubernetes: rede, RDS, balanceador, servidores e workers.
#
#   terraform init && terraform apply -var region=sa-east-1 -var image_tag=2.0.0 -var certificate_arn=arn:aws:acm:...
#
# O estado do Terraform guarda a senha do banco e a chave mestra. Use um backend cifrado, como o S3.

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

variable "image" {
  type    = string
  default = "ghcr.io/javathehutt01/pipedeck"
}

variable "image_tag" {
  description = "Uma versão fixa. Com latest, cada tarefa nova poderia trazer outra versão."
  type        = string

  validation {
    condition     = var.image_tag != "latest"
    error_message = "Escolha uma versão, e não latest."
  }
}

variable "certificate_arn" {
  description = "Certificado do ACM para o endereço público."
  type        = string
}

variable "allowed_cidrs" {
  description = "Redes que abrem a tela e a API."
  type        = list(string)
  default     = ["0.0.0.0/0"]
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

variable "servers" {
  type    = number
  default = 2
}

variable "workers" {
  description = "O menor e o maior número de workers. A escala segue a CPU."
  type        = object({ min = number, max = number })
  default     = { min = 2, max = 6 }
}

variable "worker_size" {
  description = "CPU (1024 é um núcleo) e memória em MB de cada worker."
  type        = object({ cpu = number, memory = number })
  default     = { cpu = 1024, memory = 2048 }
}

variable "task_policy_arns" {
  description = "Políticas do IAM para os conectores, como leitura de um bucket. A chave é um nome seu."
  type        = map(string)
  default     = {}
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

resource "aws_secretsmanager_secret" "app" {
  name = var.name
}

resource "aws_secretsmanager_secret_version" "app" {
  secret_id = aws_secretsmanager_secret.app.id
  secret_string = jsonencode({
    database-url   = module.base.database_url
    master-key     = random_bytes.master_key.base64
    admin-login    = "admin"
    admin-password = random_password.admin.result
  })
}

# ---------------------------------------------------------------- permissões

data "aws_iam_policy_document" "assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["ecs-tasks.amazonaws.com"]
    }
  }
}

data "aws_iam_policy_document" "secrets" {
  statement {
    actions   = ["secretsmanager:GetSecretValue"]
    resources = [aws_secretsmanager_secret.app.arn]
  }
}

# O ECS usa este papel para baixar a imagem, ler os segredos e gravar o log.
resource "aws_iam_role" "execution" {
  name               = "${var.name}-execution"
  assume_role_policy = data.aws_iam_policy_document.assume.json
}

resource "aws_iam_role_policy_attachment" "execution" {
  role       = aws_iam_role.execution.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AmazonECSTaskExecutionRolePolicy"
}

resource "aws_iam_role_policy" "secrets" {
  name   = "secrets"
  role   = aws_iam_role.execution.id
  policy = data.aws_iam_policy_document.secrets.json
}

# O Pipedeck usa este papel para falar com os serviços dos conectores.
resource "aws_iam_role" "task" {
  name               = "${var.name}-task"
  assume_role_policy = data.aws_iam_policy_document.assume.json
}

resource "aws_iam_role_policy_attachment" "task" {
  for_each   = var.task_policy_arns
  role       = aws_iam_role.task.name
  policy_arn = each.value
}

# ---------------------------------------------------------------- rede

resource "aws_security_group" "balancer" {
  name        = "${var.name}-balancer"
  description = "Entrada publica do Pipedeck"
  vpc_id      = module.base.vpc_id

  dynamic "ingress" {
    for_each = toset([80, 443])
    content {
      from_port   = ingress.value
      to_port     = ingress.value
      protocol    = "tcp"
      cidr_blocks = var.allowed_cidrs
    }
  }
  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = [module.base.vpc_cidr]
  }
}

resource "aws_security_group" "app" {
  name        = "${var.name}-app"
  description = "Servidores e workers do Pipedeck"
  vpc_id      = module.base.vpc_id

  ingress {
    description     = "Tela e API, so pelo balanceador"
    from_port       = 8090
    to_port         = 8090
    protocol        = "tcp"
    security_groups = [aws_security_group.balancer.id]
  }
  ingress {
    description = "Metricas, para um Prometheus na mesma rede"
    from_port   = 9090
    to_port     = 9090
    protocol    = "tcp"
    cidr_blocks = [module.base.vpc_cidr]
  }
  # Cada conector tem um endereço, então a saída fica aberta.
  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }
}

resource "aws_lb" "app" {
  name                       = var.name
  load_balancer_type         = "application"
  subnets                    = module.base.public_subnets
  security_groups            = [aws_security_group.balancer.id]
  drop_invalid_header_fields = true
  # A tela recebe os eventos por uma resposta que fica aberta.
  idle_timeout = 300
}

resource "aws_lb_target_group" "app" {
  name                 = var.name
  port                 = 8090
  protocol             = "HTTP"
  target_type          = "ip"
  vpc_id               = module.base.vpc_id
  deregistration_delay = 30

  health_check {
    path                = "/readyz"
    interval            = 10
    healthy_threshold   = 2
    unhealthy_threshold = 3
  }
}

resource "aws_lb_listener" "https" {
  load_balancer_arn = aws_lb.app.arn
  port              = 443
  protocol          = "HTTPS"
  ssl_policy        = "ELBSecurityPolicy-TLS13-1-2-2021-06"
  certificate_arn   = var.certificate_arn

  default_action {
    type             = "forward"
    target_group_arn = aws_lb_target_group.app.arn
  }
}

resource "aws_lb_listener" "http" {
  load_balancer_arn = aws_lb.app.arn
  port              = 80
  protocol          = "HTTP"

  default_action {
    type = "redirect"
    redirect {
      port        = "443"
      protocol    = "HTTPS"
      status_code = "HTTP_301"
    }
  }
}

# ---------------------------------------------------------------- tarefas

resource "aws_cloudwatch_log_group" "app" {
  name              = "/${var.name}"
  retention_in_days = 30
}

resource "aws_ecs_cluster" "main" {
  name = var.name
}

locals {
  secret = { for key in ["database-url", "master-key", "admin-login", "admin-password"] : key => "${aws_secretsmanager_secret.app.arn}:${key}::" }

  # O servidor e o worker são a mesma imagem com outro comando.
  parts = {
    server = { cpu = 512, memory = 1024 }
    worker = { cpu = var.worker_size.cpu, memory = var.worker_size.memory }
  }
}

resource "aws_ecs_task_definition" "app" {
  for_each                 = local.parts
  family                   = "${var.name}-${each.key}"
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = each.value.cpu
  memory                   = each.value.memory
  execution_role_arn       = aws_iam_role.execution.arn
  task_role_arn            = aws_iam_role.task.arn

  runtime_platform {
    operating_system_family = "LINUX"
    cpu_architecture        = "ARM64"
  }
  volume { name = "data" }

  container_definitions = jsonencode([{
    name      = "pipedeck"
    image     = "${var.image}:${var.image_tag}"
    command   = [each.key]
    essential = true

    readonlyRootFilesystem = true
    linuxParameters        = { capabilities = { drop = ["ALL"] }, initProcessEnabled = false }
    mountPoints            = [{ sourceVolume = "data", containerPath = "/data" }]
    portMappings           = [for port in each.key == "server" ? [8090, 9090] : [9090] : { containerPort = port }]
    # Tempo para entregar o que está em andamento e soltar os pipelines.
    stopTimeout = 60

    environment = [
      { name = "PIPEDECK_TRUSTED_PROXIES", value = module.base.vpc_cidr },
      { name = "TMPDIR", value = "/data" }, # a única pasta com escrita
      { name = "RUST_LOG", value = "info" },
    ]
    secrets = [
      { name = "PIPEDECK_DATABASE_URL", valueFrom = local.secret["database-url"] },
      { name = "PIPEDECK_MASTER_KEY", valueFrom = local.secret["master-key"] },
      { name = "PIPEDECK_ADMIN_LOGIN", valueFrom = local.secret["admin-login"] },
      { name = "PIPEDECK_ADMIN_PASSWORD", valueFrom = local.secret["admin-password"] },
    ]
    healthCheck = { command = ["CMD", "/pipedeck", "healthcheck"], interval = 10, timeout = 5, retries = 6, startPeriod = 60 }
    logConfiguration = {
      logDriver = "awslogs"
      options = {
        awslogs-group         = aws_cloudwatch_log_group.app.name
        awslogs-region        = var.region
        awslogs-stream-prefix = each.key
      }
    }
  }])
}

resource "aws_ecs_service" "app" {
  for_each        = local.parts
  name            = each.key
  cluster         = aws_ecs_cluster.main.id
  task_definition = aws_ecs_task_definition.app[each.key].arn
  launch_type     = "FARGATE"
  desired_count   = each.key == "server" ? var.servers : var.workers.min

  # A tarefa nova entra antes de a antiga sair. Se ela não fica de pé, o ECS volta para a versão anterior.
  deployment_minimum_healthy_percent = 100
  deployment_maximum_percent         = 200
  deployment_circuit_breaker {
    enable   = true
    rollback = true
  }

  network_configuration {
    subnets         = module.base.private_subnets
    security_groups = [aws_security_group.app.id]
  }

  dynamic "load_balancer" {
    for_each = each.key == "server" ? [1] : []
    content {
      target_group_arn = aws_lb_target_group.app.arn
      container_name   = "pipedeck"
      container_port   = 8090
    }
  }

  # A escala automática muda o número de workers.
  lifecycle { ignore_changes = [desired_count] }
  depends_on = [aws_lb_listener.https, aws_secretsmanager_secret_version.app, aws_iam_role_policy.secrets, aws_iam_role_policy_attachment.execution]
}

resource "aws_appautoscaling_target" "worker" {
  service_namespace  = "ecs"
  resource_id        = "service/${aws_ecs_cluster.main.name}/${aws_ecs_service.app["worker"].name}"
  scalable_dimension = "ecs:service:DesiredCount"
  min_capacity       = var.workers.min
  max_capacity       = var.workers.max
}

resource "aws_appautoscaling_policy" "worker" {
  name               = "cpu"
  policy_type        = "TargetTrackingScaling"
  service_namespace  = aws_appautoscaling_target.worker.service_namespace
  resource_id        = aws_appautoscaling_target.worker.resource_id
  scalable_dimension = aws_appautoscaling_target.worker.scalable_dimension

  target_tracking_scaling_policy_configuration {
    target_value = 70
    # Tirar um worker para os pipelines dele por alguns segundos. Por isso a descida é lenta.
    scale_in_cooldown  = 900
    scale_out_cooldown = 60
    predefined_metric_specification { predefined_metric_type = "ECSServiceAverageCPUUtilization" }
  }
}

output "balancer" {
  description = "Aponte o DNS do seu endereço para este nome."
  value       = aws_lb.app.dns_name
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
