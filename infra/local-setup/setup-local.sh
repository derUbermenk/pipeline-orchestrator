#!/usr/bin/env bash
# Local setup: shared folder permissions, then the kind cluster. Safe to rerun.
set -euo pipefail
cluster="${1:?usage: ./setup-local.sh <cluster-name>}"
cd "$(dirname "${BASH_SOURCE[0]}")"

if [[ -f .env ]]; then source .env; fi
: "${PIPELINES_DIR:?set it in .env}"
[[ -d "$PIPELINES_DIR" ]] || { echo "No such folder: $PIPELINES_DIR" >&2; exit 1; }
: "${SHARED_GID:?set it in .env (see: id -g)}"
command -v setfacl >/dev/null || { echo "setfacl not found: install the acl package" >&2; exit 1; }

mkdir -p "$PIPELINES_DIR/logs"

if kind get clusters 2>/dev/null | grep -qxF -- "$cluster"; then
  echo "Cluster $cluster already exists, skipping"
else
  export PIPELINES_DIR
  envsubst '${PIPELINES_DIR}' < kind-config.tpl.yaml \
    | kind create cluster --name "$cluster" --config -
fi
