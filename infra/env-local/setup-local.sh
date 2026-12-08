#!/usr/bin/env bash
# Local setup: log folder, kind cluster, then Postgres. Safe to rerun.
# Usage: ./setup-local.sh <cluster-name> <env-file>
# Expects kind-config.tpl.yaml and docker-compose.yaml next to this script.
set -euo pipefail
usage="usage: ./setup-local.sh <cluster-name> <env-file>"
cluster="${1:?$usage}"
env_file="${2:?$usage}"
[[ -f "$env_file" ]] || { echo "No such env file: $env_file" >&2; exit 1; }
env_file=$(realpath "$env_file")   # resolve before changing folder
cd "$(dirname "${BASH_SOURCE[0]}")"

source "$env_file"
: "${PIPELINES_DIR:?set it in the env file}"
[[ -d "$PIPELINES_DIR" ]] || { echo "No such folder: $PIPELINES_DIR" >&2; exit 1; }

# 1. Create as yourself, so it isn't created as root at mount time
mkdir -p "$PIPELINES_DIR/logs"

# 2. kind cluster
if kind get clusters 2>/dev/null | grep -qxF -- "$cluster"; then
  echo "Cluster $cluster already exists, skipping"
else
  export PIPELINES_DIR
  envsubst '${PIPELINES_DIR}' < kind-config.tpl.yaml \
    | kind create cluster --name "$cluster" --config -
fi

# 3. Postgres (after kind, which creates the "kind" Docker network)
docker compose --env-file "$env_file" up --wait --wait-timeout 120