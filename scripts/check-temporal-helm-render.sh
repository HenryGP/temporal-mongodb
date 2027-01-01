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
  'args: ["schema-init", "-database", "$(MONGODB_DATABASE)"]' \
  'key: MONGODB_DATABASE' \
  'secretKeyRef:' \
  'name: temporal-mongodb-credentials' \
  'name: temporal-namespace'; do
  if ! grep -Fq -- "${expected}" "${rendered}"; then
    echo "rendered chart is missing expected content: ${expected}" >&2
    exit 1
  fi
done

zero_backoff_rendered="$(mktemp)"
service_account_rendered="$(mktemp)"
trap 'rm -f "${rendered}" "${zero_backoff_rendered}" "${service_account_rendered}"' EXIT
"${helm_bin}" template temporal "${chart_dir}" --namespace temporal \
  -f "${repo_root}/examples/helm/values-mongodb.yaml" \
  --set schema.mongodb.backoffLimit=0 > "${zero_backoff_rendered}"
if ! grep -Eq '^  backoffLimit: 0$' "${zero_backoff_rendered}"; then
  echo "rendered schema Job did not preserve schema.mongodb.backoffLimit=0" >&2
  exit 1
fi

"${helm_bin}" template temporal "${chart_dir}" --namespace temporal \
  -f "${repo_root}/examples/helm/values-mongodb.yaml" \
  --set schema.serviceAccount.create=true \
  --show-only templates/serviceaccount.yaml > "${service_account_rendered}"
if ! awk '
  /^  name: temporal-schema$/ { target = 1 }
  target && /helm.sh\/hook: pre-install, pre-upgrade/ { hook = 1 }
  target && /helm.sh\/hook-weight: "-10"/ { earlier_weight = 1 }
  END { exit !(target && hook && earlier_weight) }
' "${service_account_rendered}"; then
  echo "schema ServiceAccount must be created by an earlier Helm hook than the MongoDB schema Job" >&2
  exit 1
fi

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
