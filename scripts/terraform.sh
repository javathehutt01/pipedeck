#!/usr/bin/env bash
# Confere os módulos do Terraform sem conta na nuvem: formato, validação e um plano com provedores simulados.
#
#   scripts/terraform.sh           os quatro módulos
#   scripts/terraform.sh aws ecs   só alguns
set -euo pipefail
cd "$(dirname "$0")/../deploy/terraform"

# Os provedores têm centenas de MB. Com o cache, os módulos dividem uma cópia só.
export TF_PLUGIN_CACHE_DIR=${TF_PLUGIN_CACHE_DIR:-$HOME/.cache/pipedeck-terraform} TF_IN_AUTOMATION=1
mkdir -p "$TF_PLUGIN_CACHE_DIR"

terraform fmt -check -recursive -diff
[ $# -gt 0 ] || set -- aws gcp ecs cloudrun
# Um "init" por vez: o cache não aceita dois ao mesmo tempo.
for module in "$@"; do
  terraform -chdir="$module" init -backend=false -input=false -lockfile=readonly -no-color >/dev/null
done
pids=()
for module in "$@"; do
  {
    out=$(terraform -chdir="$module" validate -no-color && terraform -chdir="$module" test -no-color) || { echo "erro: $module"$'\n'"$out" >&2; exit 1; }
    echo "ok $module"
  } &
  pids+=($!)
done
status=0
for pid in "${pids[@]}"; do wait "$pid" || status=1; done
exit $status
