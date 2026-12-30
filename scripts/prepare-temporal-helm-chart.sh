#!/usr/bin/env bash
set -euo pipefail

chart_version=1.10.0
chart_sha256=e384688040856592b76f52a7d35f1ea19de1ca3e1ceb7faba734e1054872b6b7
chart_url="https://github.com/temporalio/helm-charts/releases/download/temporal-${chart_version}/temporal-${chart_version}.tgz"
chart_dir="${1:-.build/temporal-chart}"
archive_path="${TEMPORAL_HELM_CHART_ARCHIVE:-${chart_dir%/}.archive/temporal-${chart_version}.tgz}"
script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
repo_root="$(cd "${script_dir}/.." && pwd)"

mkdir -p "$(dirname "${archive_path}")"
if [[ -n "${TEMPORAL_HELM_CHART_ARCHIVE:-}" ]]; then
  if [[ ! -s "${archive_path}" ]]; then
    echo "Temporal Helm chart archive not found or empty: ${archive_path}" >&2
    exit 1
  fi
elif [[ ! -s "${archive_path}" ]]; then
  curl --fail --location --silent --show-error "${chart_url}" --output "${archive_path}"
fi
actual_sha256="$(shasum -a 256 "${archive_path}" | awk '{print $1}')"
if [[ "${actual_sha256}" != "${chart_sha256}" ]]; then
  echo "Temporal Helm chart ${chart_version} checksum mismatch: expected ${chart_sha256}, got ${actual_sha256}" >&2
  exit 1
fi

rm -rf "${chart_dir}"
mkdir -p "${chart_dir}"
tar -xzf "${archive_path}" --strip-components=1 -C "${chart_dir}"
patch --batch --forward --fuzz=0 --directory "${chart_dir}" --strip=1 < "${repo_root}/charts/temporal-mongodb-plugin/patches/temporal-${chart_version}.patch"
printf 'Prepared Temporal Helm chart %s with MongoDB plugin patch at %s\n' "${chart_version}" "${chart_dir}"
