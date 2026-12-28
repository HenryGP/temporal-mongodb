#!/bin/sh
# Starts two isolated Temporal clusters to test namespace and history replication.
set -eu
root=$(pwd)
dlq_mode=${TEMPORAL_TEST_DLQ_MODE:-v2}
case "$dlq_mode" in v1|v2) ;; *) echo "TEMPORAL_TEST_DLQ_MODE must be v1 or v2" >&2; exit 1 ;; esac
export TEMPORAL_TEST_DLQ_MODE="$dlq_mode"
task_tmp=$(mktemp -d "${TMPDIR:-/tmp}/temporal-replication-test.XXXXXX")
suffix=$(od -An -N12 -tx1 /dev/urandom | tr -d ' \n')
mongo_container=temporal-mongodb_mongodb_1
mongo_a="temporal_xdc_a_$suffix"
mongo_b="temporal_xdc_b_$suffix"
pg_container="temporal-xdc-pg-$suffix"
pid_a=
pid_b=
mongo_created=0
if podman container exists "$pg_container"; then rm -rf "$task_tmp"; echo "Temporary container name already exists" >&2; exit 1; fi
podman exec "$mongo_container" mongosh --quiet --eval "const n=db.adminCommand({listDatabases:1,nameOnly:true}).databases.map(d=>d.name); quit(n.includes('$mongo_a') || n.includes('$mongo_b') ? 1 : 0)"
cleanup() {
  status=$?
  trap - EXIT INT TERM
  if [ "$status" -ne 0 ]; then
    if [ -f "$task_tmp/a.log" ]; then tail -60 "$task_tmp/a.log" >&2; fi
    if [ -f "$task_tmp/b.log" ]; then tail -60 "$task_tmp/b.log" >&2; fi
  fi
  for pid in "$pid_a" "$pid_b"; do if [ -n "$pid" ]; then kill "$pid" >/dev/null 2>&1 || true; fi; done
  for pid in "$pid_a" "$pid_b"; do if [ -n "$pid" ]; then wait "$pid" >/dev/null 2>&1 || true; fi; done
  podman rm -fv "$pg_container" >/dev/null 2>&1 || true
  if [ "$mongo_created" -eq 1 ]; then podman exec "$mongo_container" mongosh --quiet --eval "db.getSiblingDB('$mongo_a').dropDatabase(); db.getSiblingDB('$mongo_b').dropDatabase()" >/dev/null 2>&1 || true; fi
  rm -rf "$task_tmp"
  exit "$status"
}
trap cleanup EXIT INT TERM
for port in 7233 7234 7235 7239 6933 6934 6935 6939 7243 7936 8000 8233 8234 8235 8239 7933 7934 7935 7939 8243 8936 9000; do
  if nc -z 127.0.0.1 "$port" >/dev/null 2>&1; then echo "Port $port is already in use" >&2; exit 1; fi
done
GOWORK=off mise exec -- go build -o "$task_tmp/server" ./cmd/temporal-server
GOWORK=off mise exec -- go build -o "$task_tmp/schema" ./cmd/temporal-mongodb
GOWORK=off mise exec -- go build -tags test_dep -o "$task_tmp/testserver" ./integration/testserver
mkdir "$task_tmp/toolmod"
cp go.mod go.sum "$task_tmp/toolmod/"
arch=$(podman info --format '{{.Host.Arch}}')
server_dir=$(GOWORK=off mise exec -- go list -m -f '{{.Dir}}' go.temporal.io/server)
GOOS=linux GOARCH="$arch" CGO_ENABLED=0 GOWORK=off mise exec -- go -C "$task_tmp/toolmod" build -mod=mod -o "$task_tmp/sql-tool" go.temporal.io/server/cmd/tools/sql
python3 - "$root/config/development-mongodb.yaml" "$task_tmp" "$dlq_mode" <<'PY'
import pathlib, sys
base = pathlib.Path(sys.argv[1]).read_text()
out = pathlib.Path(sys.argv[2])
dynamic = 'system.clusterMetadataRefreshInterval:\n  - value: 1s\n'
if sys.argv[3] == 'v1':
    dynamic += 'history.enableHistoryReplicationDLQV2:\n  - value: false\nhistory.enableTransitionHistory:\n  - value: false\n'
(out / 'dynamic.yaml').write_text(dynamic)
for name, version, suffix in [('cluster-a', 1, 'a'), ('cluster-b', 2, 'b')]:
    text = base.replace('enableGlobalNamespace: false', 'enableGlobalNamespace: true').replace('failoverVersionIncrement: 10', 'failoverVersionIncrement: 100')
    text = text.replace('"active"', f'"{name}"').replace('    active:', f'    {name}:')
    text = text.replace('initialFailoverVersion: 1', f'initialFailoverVersion: {version}')
    text = text.replace('databaseName: "temporal_visibility"', f'databaseName: "temporal_visibility_{suffix}"')
    if suffix == 'b':
        for old, new in [('7233','8233'), ('7234','8234'), ('7235','8235'), ('7239','8239'), ('6933','7933'), ('6934','7934'), ('6935','7935'), ('6939','7939'), ('7243','8243'), ('7936','8936'), ('8000','9000')]:
            text = text.replace(old, new)
    text += f'\ndynamicConfigClient:\n  filepath: "{out / "dynamic.yaml"}"\n  pollInterval: 5s\n'
    (out / f'{suffix}.yaml').write_text(text)
PY
podman run -d --name "$pg_container" --memory 256m -p 127.0.0.1::5432 -e POSTGRES_PASSWORD=temporary-local-test postgres:16-alpine >/dev/null
ready=0
for attempt in $(seq 1 30); do
  if podman exec "$pg_container" pg_isready -U postgres >/dev/null 2>&1; then ready=1; break; fi
  sleep 1
done
[ "$ready" -eq 1 ] || { echo "PostgreSQL did not become ready" >&2; exit 1; }
podman exec "$pg_container" mkdir /tmp/visibility
podman cp "$task_tmp/sql-tool" "$pg_container:/tmp/sql-tool"
podman cp "$server_dir/schema/postgresql/v12/visibility/versioned/." "$pg_container:/tmp/visibility"
for database in temporal_visibility_a temporal_visibility_b; do
  podman exec "$pg_container" createdb -U postgres "$database"
  for args in 'setup-schema -v 0.0' 'update-schema -d /tmp/visibility'; do
    # Intentional word splitting: arguments above are fixed, not user input.
    if ! podman exec -e SQL_HOST=127.0.0.1 -e SQL_PORT=5432 -e SQL_USER=postgres -e SQL_PASSWORD=temporary-local-test -e SQL_PLUGIN=postgres12 -e "SQL_DATABASE=$database" "$pg_container" /tmp/sql-tool $args >"$task_tmp/sql.log" 2>&1; then cat "$task_tmp/sql.log" >&2; exit 1; fi
  done
done
pg_port=$(podman port "$pg_container" 5432/tcp | head -1 | awk -F: '{print $NF}' | tr -d '\r')
[ -n "$pg_port" ] || { echo "PostgreSQL host port not found" >&2; exit 1; }
export MONGODB_URI='mongodb://localhost:27017/?replicaSet=rs0&directConnection=true'
export POSTGRES_USER=postgres POSTGRES_PASSWORD=temporary-local-test POSTGRES_ADDRESS="127.0.0.1:$pg_port"
mongo_created=1
"$task_tmp/schema" schema-init -database "$mongo_a"
"$task_tmp/schema" schema-init -database "$mongo_b"
MONGODB_DATABASE="$mongo_a" "$task_tmp/server" -config-file "$task_tmp/a.yaml" >"$task_tmp/a.log" 2>&1 &
pid_a=$!
export TEMPORAL_TEST_DLQ_NAMESPACE="mongodb-dlq-$suffix" TEMPORAL_TEST_DLQ_WORKFLOW="workflow-dlq-$suffix" TEMPORAL_TEST_DLQ_MARKER="$task_tmp/fault.marker"
MONGODB_DATABASE="$mongo_b" "$task_tmp/testserver" -config-file "$task_tmp/b.yaml" >"$task_tmp/b.log" 2>&1 &
pid_b=$!
ready=0
for attempt in $(seq 1 120); do
  if nc -z 127.0.0.1 7233 >/dev/null 2>&1 && nc -z 127.0.0.1 8233 >/dev/null 2>&1; then ready=1; break; fi
  if ! kill -0 "$pid_a" >/dev/null 2>&1 || ! kill -0 "$pid_b" >/dev/null 2>&1; then echo "A Temporal cluster exited before becoming ready" >&2; exit 1; fi
  sleep 1
done
[ "$ready" -eq 1 ] || { echo "Temporal clusters did not become ready" >&2; exit 1; }
export TEMPORAL_TEST_CLUSTER_A=127.0.0.1:7233 TEMPORAL_TEST_CLUSTER_B=127.0.0.1:8233 TEMPORAL_TEST_MONGO_DB_B="$mongo_b"
GOWORK=off mise exec -- go test -tags server_integration -run '^TestServerReplication$' -count=1 -v -timeout 7m ./integration
GOWORK=off mise exec -- go test -tags server_integration -run '^TestServerZFailureGeneratedDLQs$' -count=1 -v -timeout 7m ./integration
