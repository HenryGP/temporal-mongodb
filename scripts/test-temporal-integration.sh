#!/bin/sh
# Starts a temporary Temporal Server; removes only the resources created here.
set -eu
root=$(pwd)
task_tmp=$(mktemp -d "${TMPDIR:-/tmp}/temporal-server-test.XXXXXX")
suffix=$(od -An -N12 -tx1 /dev/urandom | tr -d ' \n')
mongo_container=temporal-mongodb_mongodb_1
mongo_db="temporal_smoke_$suffix"
server_pid=
mongo_created=0
podman exec "$mongo_container" mongosh --quiet --eval "const names=db.adminCommand({listDatabases:1,nameOnly:true}).databases.map(d=>d.name); quit(names.includes('$mongo_db') ? 1 : 0)"
cleanup() {
  status=$?
  trap - EXIT INT TERM
  if [ "$status" -ne 0 ] && [ -f "$task_tmp/server.log" ]; then tail -100 "$task_tmp/server.log" >&2; fi
  if [ -n "$server_pid" ]; then kill "$server_pid" >/dev/null 2>&1 || true; wait "$server_pid" >/dev/null 2>&1 || true; fi
  if [ "$mongo_created" -eq 1 ]; then podman exec "$mongo_container" mongosh --quiet --eval "db.getSiblingDB('$mongo_db').dropDatabase()" >/dev/null 2>&1 || true; fi
  rm -rf "$task_tmp"
  exit "$status"
}
trap cleanup EXIT INT TERM
for port in 7233 7234 7235 7239 6933 6934 6935 6939 7243 7936 8000; do
  if nc -z 127.0.0.1 "$port" >/dev/null 2>&1; then echo "Port $port is already in use" >&2; exit 1; fi
done
GOWORK=off mise exec -- go build -o "$task_tmp/server" ./cmd/temporal-server
GOWORK=off mise exec -- go build -o "$task_tmp/schema" ./cmd/temporal-mongodb
export MONGODB_URI='mongodb://localhost:27017/?replicaSet=rs0&directConnection=true'
export MONGODB_DATABASE="$mongo_db"
mongo_created=1
"$task_tmp/schema" schema-init -database "$mongo_db"
"$task_tmp/server" -config-file "$root/config/development-mongodb.yaml" >"$task_tmp/server.log" 2>&1 &
server_pid=$!
ready=0
for attempt in $(seq 1 120); do
  if nc -z 127.0.0.1 7233 >/dev/null 2>&1; then ready=1; break; fi
  if ! kill -0 "$server_pid" >/dev/null 2>&1; then echo "Temporal Server exited before becoming ready" >&2; exit 1; fi
  sleep 1
done
[ "$ready" -eq 1 ] || { echo "Temporal Server did not become ready" >&2; exit 1; }
TEMPORAL_TEST_ADDRESS=127.0.0.1:7233 GOWORK=off mise exec -- go test -tags server_integration -run '^TestServerWorkflowAndVisibility$' -count=1 -v ./integration
export TEMPORAL_TEST_ADDRESS=127.0.0.1:7233 TEMPORAL_RECOVERY_FILE="$task_tmp/recovery.json"
GOWORK=off mise exec -- go test -tags server_integration -run '^TestStartRecoveryWorkflow$' -count=1 -v ./integration
kill "$server_pid"
wait "$server_pid" || true
server_pid=
"$task_tmp/server" -config-file "$root/config/development-mongodb.yaml" >>"$task_tmp/server.log" 2>&1 &
server_pid=$!
ready=0
for attempt in $(seq 1 120); do
  if nc -z 127.0.0.1 7233 >/dev/null 2>&1; then ready=1; break; fi
  if ! kill -0 "$server_pid" >/dev/null 2>&1; then echo "Temporal Server exited before restart completed" >&2; exit 1; fi
  sleep 1
done
[ "$ready" -eq 1 ] || { echo "Temporal Server did not become ready after restart" >&2; exit 1; }
GOWORK=off mise exec -- go test -tags server_integration -run '^TestCompleteRecoveryWorkflow$' -count=1 -v ./integration
