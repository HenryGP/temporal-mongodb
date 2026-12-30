#!/usr/bin/env bash
set -euo pipefail

chart_dir="${1:?usage: check-temporal-helm-render.sh CHART_DIR}"
helm_bin="${HELM_BIN:-helm}"
repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
rendered="$(mktemp)"
trap 'rm -f "${rendered}"' EXIT

"${helm_bin}" lint "${chart_dir}" -f "${repo_root}/examples/helm/values-mongodb.yaml"
"${helm_bin}" template temporal "${chart_dir}" --namespace temporal \
  -f "${repo_root}/examples/helm/values-mongodb.yaml" > "${rendered}"

for expected in \
  'name: mongodb' \
  'indexName: temporal' \
  'indexName: temporal_visibility' \
  'uri: {{ env "MONGODB_URI" | quote }}' \
  'database: {{ env "MONGODB_DATABASE" | quote }}' \
  'name: temporal-mongodb-schema' \
  'secretKeyRef:' \
  'name: temporal-mongodb-credentials' \
  'name: temporal-namespace'; do
  if ! grep -Fq -- "${expected}" "${rendered}"; then
    echo "rendered chart is missing expected content: ${expected}" >&2
    exit 1
  fi
done

for forbidden in \
  'temporal-sql-tool' \
  'temporal-cassandra-tool' \
  'temporal-elasticsearch-tool' \
  'name: temporal-default-store' \
  'name: temporal-visibility-store' \
  'mongodb://' ; do
  if grep -Fq -- "${forbidden}" "${rendered}"; then
    echo "rendered chart contains forbidden content: ${forbidden}" >&2
    exit 1
  fi
done

"${helm_bin}" template temporal "${chart_dir}" --namespace temporal \
  -f "${repo_root}/examples/helm/values-mongodb.yaml" \
  -f "${repo_root}/examples/helm/values-mongodb-tls.yaml" \
  --set web.enabled=true >/dev/null
