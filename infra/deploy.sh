#!/usr/bin/env bash
# Usage: ./deploy.sh [extra helm args, e.g. -f local.values.yaml]
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")"

set -a
if [[ -f .env ]]; then source .env; fi
set +a

# Fill in the template (fails on unset or empty variables),
# then turn the port and group id back into numbers
secrets=$(yq '
  (.. | select(tag == "!!str")) |= envsubst(nu, ne) |
  .metadb.port |= from_yaml |
  .airflow.securityContexts.pod.runAsUser |= from_yaml |
  .airflow.securityContexts.pod.supplementalGroups[] |= from_yaml
' helm-chart/secrets.values.tpl.yaml)

# One --set-file per private key in GIT_KEYS_DIR; the file name is the key name
: "${GIT_KEYS_DIR:?set it to the folder holding the git keys}"
key_args=()
for f in "$GIT_KEYS_DIR"/*; do
  [[ -f "$f" && "$f" != *.pub ]] || continue
  name=$(basename "$f")
  [[ "$name" =~ ^[A-Za-z0-9_-]+$ ]] || { echo "Bad key file name: $name" >&2; exit 1; }
  key_args+=(--set-file "gitKeys.keys.$name=$f")
done
(( ${#key_args[@]} )) || { echo "No keys found in $GIT_KEYS_DIR" >&2; exit 1; }

# key_args holds one --set-file per git key (built by the loop above)
helm upgrade --install airflow helm-chart \
  --kube-context "${KUBE_CONTEXT:-kind-sera}" \
  --namespace airflow --create-namespace \
  "${key_args[@]}" \
  "$@" \
  -f - <<< "$secrets"
