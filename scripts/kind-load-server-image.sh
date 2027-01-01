#!/usr/bin/env bash
set -euo pipefail

cluster_name="${KIND_CLUSTER_NAME:-temporal-mongodb}"
server_image="${SERVER_IMAGE:-temporal-mongodb-server:dev}"

if ! podman image exists "${server_image}"; then
  echo "Podman image not found: ${server_image}; build it with make server-image SERVER_IMAGE=${server_image}" >&2
  exit 1
fi
if ! KIND_EXPERIMENTAL_PROVIDER=podman kind get clusters | grep -Fxq "${cluster_name}"; then
  echo "kind cluster ${cluster_name} does not exist; run scripts/setup-kind-cluster.sh first" >&2
  exit 1
fi

case "${server_image}" in
  localhost/*) image_name="${server_image#localhost/}" ;;
  */*) echo "SERVER_IMAGE must be a local unqualified image name (optionally with localhost/): ${server_image}" >&2; exit 1 ;;
  *) image_name="${server_image}" ;;
esac
containerd_image="docker.io/library/${image_name}"
archive="$(mktemp)"
trap 'rm -f "${archive}"' EXIT
podman tag "${server_image}" "${containerd_image}"
podman save --format docker-archive --output "${archive}" "${containerd_image}"
while IFS= read -r node; do
  podman exec -i "${node}" ctr -n k8s.io images import - < "${archive}"
done < <(KIND_EXPERIMENTAL_PROVIDER=podman kind get nodes --name "${cluster_name}")
printf 'Loaded %s into kind cluster %s\n' "${containerd_image}" "${cluster_name}"
