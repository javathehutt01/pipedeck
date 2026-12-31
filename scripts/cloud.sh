#!/usr/bin/env bash
# Publica a imagem e instala o Pipedeck em um cluster na nuvem. O Makefile chama este arquivo.
#
#   REGISTRY=... TAG=... scripts/cloud.sh publish
#   KUBE_CONTEXT=... REGISTRY=... TAG=... DATABASE_URL=... scripts/cloud.sh deploy
#
# Com CLOUD=aws ou CLOUD=gcp, REGISTRY e DATABASE_URL vêm do Terraform de deploy/terraform, se você o usou.
set -euo pipefail
cd "$(dirname "$0")/.."

cloud=${CLOUD:-}
namespace=${NAMESPACE:-pipedeck}
release=${RELEASE:-pipedeck}
secret=${SECRET:-pipedeck}
tag=${TAG:-$(git describe --tags --always --dirty 2>/dev/null || date +%Y%m%d%H%M)}

die() {
  echo "erro: $*" >&2
  exit 1
}

[ -z "$cloud" ] || [ -f "deploy/cloud/$cloud.yaml" ] || die "CLOUD aceita aws ou gcp"

# Lê uma saída do Terraform. Sem Terraform, devolve vazio.
output() {
  local dir=deploy/terraform/$cloud
  if [ -n "$cloud" ] && [ -d "$dir/.terraform" ]; then
    terraform -chdir="$dir" output -raw "$1" 2>/dev/null || true
  fi
}

registry=${REGISTRY:-$(output registry)}

# A arquitetura desta máquina é o padrão: compilar para a outra por emulação leva horas.
# Para as duas, use as imagens do lançamento no GHCR ou um construtor do buildx com uma máquina de cada.
publish() {
  local platform
  platform=${PLATFORMS:-linux/$(docker version --format '{{.Server.Arch}}')}
  docker buildx build ${BUILDER:+--builder "$BUILDER"} --platform "$platform" --build-arg "VERSION=$tag" --push -t "$registry/pipedeck:$tag" .
  echo "Imagem publicada: $registry/pipedeck:$tag ($platform)."
}

deploy() {
  # O contexto vem sempre escrito. O contexto atual do kubectl pode ser de outro cluster.
  [ -n "${KUBE_CONTEXT:-}" ] || die "defina KUBE_CONTEXT. Os contextos estão em: kubectl config get-contexts"
  local kube=(kubectl --context "$KUBE_CONTEXT" -n "$namespace") database password="" values=() created="" restart=""
  "${kube[@]}" create namespace "$namespace" --dry-run=client -o yaml | "${kube[@]}" apply -f - >/dev/null
  database=${DATABASE_URL:-$(output database_url)}

  if [ -n "$("${kube[@]}" get secret "$secret" --ignore-not-found -o name)" ]; then
    # A chave mestra abre as credenciais guardadas. Uma instalação que já existe nunca ganha outra.
    if [ -n "$database" ] && [ "$(stored database-url)" != "$database" ]; then
      patch database-url "$database"
      restart=1
    fi
  else
    [ -n "$database" ] || die "defina DATABASE_URL, por exemplo postgres://usuario:senha@host:5432/pipedeck?sslmode=require"
    password=${ADMIN_PASSWORD:-$(openssl rand -hex 12)}
    # Os valores vão pela entrada padrão. Na linha de comando, outros processos da máquina leriam.
    "${kube[@]}" create -f - >/dev/null <<YAML
apiVersion: v1
kind: Secret
metadata: { name: $secret }
data:
  database-url: $(encode "$database")
  master-key: $(encode "$(openssl rand -base64 32)")
  admin-login: $(encode "${ADMIN_LOGIN:-admin}")
  admin-password: $(encode "$password")
YAML
    created=1
  fi

  [ -z "$cloud" ] || values+=(-f "deploy/cloud/$cloud.yaml")
  [ -z "${HOST:-}" ] || values+=(--set "ingress.enabled=true,ingress.host=$HOST")
  [ -z "${CERTIFICATE_ARN:-}" ] || values+=(--set "certificateArns={$CERTIFICATE_ARN}")
  [ -z "${VALUES:-}" ] || values+=(-f "$VALUES")
  helm upgrade --install "$release" deploy/chart --kube-context "$KUBE_CONTEXT" -n "$namespace" --wait --timeout 10m \
    --set "state=postgres,secret.existingSecret=$secret,image.repository=${registry:-ghcr.io/javathehutt01}/pipedeck" \
    --set-string "image.tag=$tag" ${values[@]+"${values[@]}"} >/dev/null

  if [ -n "$restart" ]; then # os pods só leem o Secret quando iniciam
    "${kube[@]}" rollout restart deployment -l "app.kubernetes.io/instance=$release" >/dev/null
    "${kube[@]}" rollout status deployment -l "app.kubernetes.io/instance=$release" --timeout 5m >/dev/null
  fi

  echo "Pipedeck $tag instalado em $KUBE_CONTEXT."
  if [ -n "${HOST:-}" ]; then
    echo "Aponte o DNS de $HOST para o endereço abaixo e abra https://$HOST"
    "${kube[@]}" get ingress -l "app.kubernetes.io/instance=$release"
  else
    echo "Sem HOST, a tela só abre por um túnel. Rode o comando abaixo e abra http://localhost:8090"
    echo "  kubectl --context $KUBE_CONTEXT -n $namespace port-forward $("${kube[@]}" get service -l "app.kubernetes.io/instance=$release,!pipedeck.dev/port" -o name) 8090:80"
  fi
  if [ -n "$created" ]; then
    echo "Entre com o usuário ${ADMIN_LOGIN:-admin} e a senha $password"
    echo "Guarde uma cópia da chave mestra em um cofre. Sem ela, ninguém abre as credenciais dos conectores."
    echo "  kubectl --context $KUBE_CONTEXT -n $namespace get secret $secret -o jsonpath='{.data.master-key}' | base64 -d"
  fi
}

stored() { "${kube[@]}" get secret "$secret" -o "jsonpath={.data.$1}" | base64 -d; }

encode() { printf %s "$1" | base64 | tr -d '\n'; }

patch() {
  "${kube[@]}" patch secret "$secret" --type merge --patch-file /dev/stdin >/dev/null <<<"{\"data\":{\"$1\":\"$(encode "$2")\"}}"
}

case ${1:-} in
  publish)
    [ -n "$registry" ] || die "defina REGISTRY, por exemplo REGISTRY=ghcr.io/sua-empresa"
    publish
    ;;
  deploy) deploy ;;
  *)
    sed -n '4,7s/^# \{0,1\}//p' "$0"
    exit 2
    ;;
esac
