#!/usr/bin/env bash
# Local setup: shared folder permissions, then the kind cluster. Safe to rerun.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")"

if [[ -f .env ]]; then source .env; fi
: "${PIPELINES_DIR:?set it in .env}"
[[ -d "$PIPELINES_DIR" ]] || { echo "No such folder: $PIPELINES_DIR" >&2; exit 1; }
: "${SHARED_GID:?set it in .env (see: id -g)}"
command -v setfacl >/dev/null || { echo "setfacl not found: install the acl package" >&2; exit 1; }

mkdir -p "$PIPELINES_DIR/logs"

# Only touch what you own: files created by Airflow belong to another user
mine() { find "$PIPELINES_DIR" -user "$(id -u)" "$@"; }

mine ! -type l -exec chgrp "$SHARED_GID" {} +
mine -type d -exec chmod 2775 {} +                              # setgid + group-writable
mine ! -type l -exec setfacl -m "g:$SHARED_GID:rwX" {} +              # existing contents
mine -type d -exec setfacl -d -m "g:$SHARED_GID:rwx" {} +             # new items inherit

echo "Permissions set on $PIPELINES_DIR"

# Create the kind cluster unless it already exists
if kind get clusters 2>/dev/null | grep -qx sera; then
  echo "Cluster sera already exists, skipping"
else
  export PIPELINES_DIR
  envsubst '${PIPELINES_DIR}' < kind-config.tpl.yaml \
    | kind create cluster --name sera --config -
fi
