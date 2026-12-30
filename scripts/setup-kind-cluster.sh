#!/usr/bin/env bash
set -euo pipefail

cluster_name="${KIND_CLUSTER_NAME:-temporal-mongodb}"
context_name="kind-${cluster_name}"
node_image="${KIND_NODE_IMAGE:-kindest/node:v1.37.0}"

if ! command -v podman >/dev/null 2>&1 || ! command -v kind >/dev/null 2>&1 || ! command -v kubectl >/dev/null 2>&1; then
  echo "podman, kind, and kubectl must be installed and on PATH" >&2
  exit 1
fi

if KIND_EXPERIMENTAL_PROVIDER=podman kind get clusters | grep -Fxq "${cluster_name}"; then
  echo "Using existing kind cluster ${cluster_name}"
else
  KIND_EXPERIMENTAL_PROVIDER=podman kind create cluster \
    --name "${cluster_name}" \
    --image "${node_image}" \
    --wait 120s
fi

kubectl config use-context "${context_name}"
kubectl wait --for=condition=Ready nodes --all --timeout=120s
kubectl cluster-info --context "${context_name}"
