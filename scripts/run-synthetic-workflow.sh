#!/usr/bin/env bash
set -euo pipefail

usage() {
  echo "usage: $0 TARGET [ADDRESS] [NAMESPACE] [additional synthetic-workload flags...]" >&2
  echo "examples: $0 local-server; $0 kind localhost:7233; $0 port-forward localhost:7233 default" >&2
}

if [[ $# -lt 1 ]]; then
  usage
  exit 2
fi

target="$1"
shift
address="${TEMPORAL_ADDRESS:-localhost:7233}"
namespace="${TEMPORAL_NAMESPACE:-default}"
if [[ $# -gt 0 && "$1" != --* ]]; then
  address="$1"
  shift
fi
if [[ $# -gt 0 && "$1" != --* ]]; then
  namespace="$1"
  shift
fi

GOWORK=off mise exec -- go run ./cmd/synthetic-workload \
  --target "$target" \
  --address "$address" \
  --namespace "$namespace" \
  "$@"
