# Nuvem

Este guia instala o Pipedeck na AWS ou no Google Cloud, com o estado em um Postgres gerenciado.

```
 navegador ─► balanceador com TLS ─► servidores ─► Postgres (RDS ou Cloud SQL)
                                                     ▲
                                     workers ────────┘
```

Os processos não guardam nada em disco. Você pode trocar, mover e multiplicar cada um.

## Escolha onde rodar

| Pasta em `deploy/terraform` | Nuvem | Escolha quando |
|---|---|---|
| `aws` | EKS e RDS | você já usa Kubernetes na AWS |
| `gcp` | GKE Autopilot e Cloud SQL | você já usa Kubernetes no Google Cloud |
| `ecs` | ECS Fargate e RDS | você não quer cuidar de um cluster |
| `cloudrun` | Cloud Run e Cloud SQL | o mesmo, no Google Cloud |

**Atenção:** os recursos têm custo a partir da criação. Confira o plano do Terraform antes de aceitar.

**Atenção:** os módulos passaram por validação e por um plano simulado. Ninguém ainda os aplicou em uma conta real.

O estado do Terraform guarda a senha do banco. Em `ecs` e `cloudrun`, ele guarda também a chave mestra. Use um backend cifrado.
Para produção, acrescente `-var high_availability=true`. O banco ganha uma réplica em outra zona.

## Kubernetes

Instale `terraform`, `docker`, `kubectl`, `helm` e também `aws` ou `gcloud`.

### 1. Crie a infraestrutura

Se você já tem um cluster, um Postgres e um registro de imagens, siga para o passo 2.

```sh
terraform -chdir=deploy/terraform/aws init
terraform -chdir=deploy/terraform/aws apply -var region=sa-east-1
```

No Google Cloud, use a pasta `gcp`, com `-var project=ID -var region=southamerica-east1`.

### 2. Publique a imagem

O Terraform mostra em `next_steps` os comandos de acesso ao cluster e ao registro. Rode os dois e publique:

```sh
make publish CLOUD=aws TAG=v1
```

O comando compila para a arquitetura da sua máquina. Para outra, informe `PLATFORMS=linux/amd64`. A emulação leva horas.
Confira se os nós do cluster têm a mesma arquitetura. Sem o Terraform, informe `REGISTRY=ghcr.io/sua-empresa`.

### 3. Instale

```sh
make deploy CLOUD=aws TAG=v1 KUBE_CONTEXT=pipedeck HOST=dados.empresa.com CERTIFICATE_ARN=arn:aws:acm:...
```

| Variável | Para que serve |
|---|---|
| `KUBE_CONTEXT` | o contexto do kubectl; o comando nunca usa o contexto atual sem você escrever |
| `CLOUD` | `aws` ou `gcp`; sem ela, vale qualquer Kubernetes |
| `REGISTRY`, `TAG` | onde está a imagem que você publicou |
| `DATABASE_URL` | endereço do Postgres; com `CLOUD`, vem do Terraform |
| `HOST` | endereço público; sem ele, a tela só abre por um túnel |
| `CERTIFICATE_ARN` | certificado do ACM, só na AWS |
| `VALUES` | um arquivo seu com outros valores do chart |

Na primeira vez, o comando cria um Secret com a chave mestra, o endereço do banco e a conta admin.
Ele mostra a senha uma vez. Troque a senha no primeiro acesso.

**Atenção:** guarde uma cópia da chave mestra em um cofre.

No Google Cloud, o certificado só fica pronto depois que o DNS aponta para o endereço do Ingress.

Para atualizar, rode o mesmo comando com outra `TAG`. Ele mantém a chave mestra e as contas.

## ECS Fargate

Publique a imagem em um registro que o ECS lê, como o ECR da mesma conta, e informe o endereço e a versão:

```sh
terraform -chdir=deploy/terraform/ecs init
terraform -chdir=deploy/terraform/ecs apply -var region=sa-east-1 \
  -var image=CONTA.dkr.ecr.sa-east-1.amazonaws.com/pipedeck -var image_tag=v1 -var certificate_arn=arn:aws:acm:...
```

1. Aponte o DNS do seu endereço para a saída `balancer`.
2. Leia a senha: `terraform -chdir=deploy/terraform/ecs output -raw admin_password`.
3. Guarde a chave mestra em um cofre: `terraform -chdir=deploy/terraform/ecs output -raw master_key`.

O número de workers segue a CPU, entre `workers.min` e `workers.max`.
Para um conector do S3 usar a identidade da tarefa, informe as políticas em `task_policy_arns`.

## Cloud Run

O Cloud Run não lê imagens do GHCR. Publique a imagem no Artifact Registry e informe o endereço:

```sh
terraform -chdir=deploy/terraform/cloudrun init
terraform -chdir=deploy/terraform/cloudrun apply -var project=ID -var region=southamerica-east1 \
  -var image=southamerica-east1-docker.pkg.dev/ID/pipedeck/pipedeck:v1
```

O servidor vira um serviço, com uma instância sempre no ar, porque a agenda roda nele.
Os workers viram um grupo de workers, sem escala automática. Mude o número em `workers`.

A tela nasce fechada: o Google pede uma identidade antes do login do Pipedeck.
Para abrir da sua máquina, rode `gcloud run services proxy pipedeck --region REGIAO`.
Para abrir na internet, só com o login do Pipedeck, use `-var public=true`.

Leia a senha e a chave mestra nas saídas `admin_password` e `master_key`.

## Rede dos conectores

Os workers precisam alcançar cada banco. O servidor também, porque o teste de conexão e a prévia rodam nele.

* Libere no firewall do banco a rede privada `10.40.0.0/16` ou o IP de saída do NAT.
* Prefira o IP privado, com peering ou VPN, para um banco em outra rede.

## Remover

O banco de estado tem proteção contra remoção. Para apagar tudo, desligue a proteção no console antes do `terraform destroy`.
Em `ecs` e `cloudrun`, a chave mestra também tem uma trava, `prevent_destroy`. Tire a trava do arquivo só depois de guardar a chave.
