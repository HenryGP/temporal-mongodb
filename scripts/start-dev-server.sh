#!/usr/bin/env bash
set -euo pipefail

repo_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
mongodb_uri="${MONGODB_URI:-mongodb://localhost:27017/?replicaSet=rs0&directConnection=true}"
mongodb_database="${MONGODB_DATABASE:-temporal}"
server_binary="${TEMPORAL_SERVER_BINARY:-$repo_dir/.bin/temporal-server-mongodb}"

export MONGODB_URI="$mongodb_uri"
export MONGODB_DATABASE="$mongodb_database"
export TEMPORAL_FRONTEND_BIND_ON_LOCALHOST="${TEMPORAL_FRONTEND_BIND_ON_LOCALHOST:-false}"
export TEMPORAL_FRONTEND_BIND_IP="${TEMPORAL_FRONTEND_BIND_IP:-0.0.0.0}"
mkdir -p "$(dirname -- "$server_binary")"

if [[ "${START_LOCAL_MONGODB:-1}" == "1" ]]; then
  echo "Starting the local MongoDB replica set and Temporal Web UI with Podman"
  make -C "$repo_dir" podman-up
elif [[ "${START_LOCAL_MONGODB:-1}" != "0" ]]; then
  echo "error: START_LOCAL_MONGODB must be 0 or 1" >&2
  exit 2
else
  echo "Starting the Temporal Web UI with Podman"
  make -C "$repo_dir" podman-ui-up
fi

if [[ -n "${TEMPORAL_SERVER_DIR:-}" ]]; then
  "$repo_dir/scripts/build-temporal-server.sh" "$TEMPORAL_SERVER_DIR" "$server_binary"
else
  echo "Building the MongoDB-enabled server from the pinned Go module dependency"
  (cd "$repo_dir" && GOWORK=off go build -o "$server_binary" ./cmd/temporal-server)
fi

echo "Initializing MongoDB schema in database '$mongodb_database'"
schema_ready=0
for attempt in {1..20}; do
  if (cd "$repo_dir" && GOWORK=off go run ./cmd/temporal-mongodb schema-init -database "$mongodb_database"); then
    schema_ready=1
    break
  fi
  if [[ "$attempt" -lt 20 ]]; then
    sleep 2
  fi
done
if [[ "$schema_ready" != "1" ]]; then
  echo "error: MongoDB schema initialization failed after waiting for the database" >&2
  exit 1
fi

echo "Starting Temporal frontend at 127.0.0.1:7233"
echo "Temporal Web UI: http://localhost:8080"
echo "Ctrl-C stops the server; run 'make podman-down' to stop MongoDB and the UI"
exec "$server_binary" -config-file "$repo_dir/config/development-mongodb.yaml"
