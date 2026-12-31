#!/usr/bin/env bash
# Confere o chart: o painel, os alertas, helm lint, helm template e o esquema de cada objeto, em todas as formas de instalar.
#
# O kubeconform vem do PATH ou de uma imagem fixa. Ele baixa os esquemas, então precisa de rede.
set -euo pipefail
cd "$(dirname "$0")/.."

chart=deploy/chart
out=$(mktemp -d)
trap 'rm -rf "$out"' EXIT
version=${KUBERNETES_VERSION:-1.35.0}
image=ghcr.io/yannh/kubeconform:v0.7.0@sha256:85dbef6b4b312b99133decc9c6fc9495e9fc5f92293d4ff3b7e1b30f5611823c

if command -v kubeconform >/dev/null; then
  conform() { kubeconform "$@" "$out"; }
else
  conform() { docker run --rm --network bridge --memory 256m -v "$out:/manifests:ro" "$image" "$@" /manifests; }
fi

existing=(--set secret.existingSecret=pipedeck)
everything=(--set "serviceMonitor.enabled=true,prometheusRule.enabled=true,dashboard.enabled=true,otlpEndpoint=http://jaeger:4318")

render() { # nome, e depois as opções do helm
  local name=$1
  shift
  helm lint --strict "$chart" "$@" >"$out/lint.txt" 2>&1 || { cat "$out/lint.txt" >&2; exit 1; }
  helm template pipedeck "$chart" --namespace pipedeck --kube-version "$version" "$@" >"$out/$name.yaml"
  echo "ok     $name"
}

refuse() { # o que a mensagem precisa dizer, e depois as opções do helm
  local want=$1
  shift
  if helm template pipedeck "$chart" "$@" >"$out/refused.txt" 2>&1; then
    echo "erro: o chart devia recusar: $*" >&2
    exit 1
  fi
  grep -q "$want" "$out/refused.txt" || { cat "$out/refused.txt" >&2; exit 1; }
  echo "recusa $want"
}

# Os alertas e o painel vão dentro do chart, então a prova deles é aqui.
scripts/dashboard.py --check
echo "ok     painel"
if command -v promtool >/dev/null; then promtool test rules deploy/dev/alerts.test.yaml >"$out/rules.txt" 2>&1
else docker run --rm --memory 256m -v "$PWD/deploy:/deploy:ro" --entrypoint promtool "$(sed -n 's/^ *image: \(prom\/prometheus:.*\)/\1/p' compose.yaml)" \
  test rules /deploy/dev/alerts.test.yaml >"$out/rules.txt" 2>&1
fi || { cat "$out/rules.txt" >&2; exit 1; }
echo "ok     alertas"

render default
render single -f deploy/cloud/single.yaml
render aws -f deploy/cloud/aws.yaml "${existing[@]}" --set "ingress.enabled=true,certificateArns={arn:aws:acm:sa-east-1:1:certificate/x}"
render gcp -f deploy/cloud/gcp.yaml "${existing[@]}" --set ingress.enabled=true
render own-secret --set "state=postgres,secret.databaseUrl=postgres://u:s@h/p,secret.masterKey=$(head -c 32 /dev/zero | base64),secret.adminLogin=a,secret.adminPassword=b"
render gateway --set "state=postgres,gateway.enabled=true,gateway.hosts={a.example.com},gateway.parentRefs[0].name=publico" "${existing[@]}"
render everything "${everything[@]}" --set "state=postgres,worker.autoscaling.enabled=true" "${existing[@]}"

refuse "informe secret.existingSecret" --set state=postgres
refuse "precisa de state=postgres" --set worker.autoscaling.enabled=true
refuse "escolha ingress ou gateway" --set "ingress.enabled=true,gateway.enabled=true"
refuse "additional propert" --set replicas=3
refuse "masterKey" --set secret.masterKey=curta

rm -f "$out"/*.txt
# Os objetos de fora do Kubernetes vêm do catálogo de CRDs. Os dois do GKE e um do EKS não estão lá.
conform -strict -summary -kubernetes-version "$version" \
  -schema-location default \
  -schema-location 'https://raw.githubusercontent.com/datreeio/CRDs-catalog/main/{{.Group}}/{{.ResourceKind}}_{{.ResourceAPIVersion}}.json' \
  -skip BackendConfig,FrontendConfig,ManagedCertificate,IngressClassParams
