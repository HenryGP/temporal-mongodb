#!/bin/sh
# Validate the pinned Temporal PostgreSQL visibility schema in a disposable container.
set -eu
task_tmp=$(mktemp -d "${TMPDIR:-/tmp}/temporal-pg-visibility.XXXXXX")
suffix=$(od -An -N12 -tx1 /dev/urandom | tr -d ' \n')
container="temporal-pg-visibility-$suffix"
if podman container exists "$container"; then rm -rf "$task_tmp"; echo "Temporary container name already exists" >&2; exit 1; fi
cleanup() {
  podman rm -fv "$container" >/dev/null 2>&1 || true
  rm -rf "$task_tmp"
}
trap cleanup EXIT INT TERM
cp go.mod go.sum "$task_tmp/"
arch=$(podman info --format '{{.Host.Arch}}')
server_dir=$(GOWORK=off mise exec -- go list -m -f '{{.Dir}}' go.temporal.io/server)
GOOS=linux GOARCH="$arch" CGO_ENABLED=0 GOWORK=off mise exec -- go -C "$task_tmp" build -mod=mod -o "$task_tmp/temporal-sql-tool" go.temporal.io/server/cmd/tools/sql
podman run -d --name "$container" --memory 256m -e POSTGRES_PASSWORD=temporary-local-test postgres:16-alpine >/dev/null
ready=0
for attempt in $(seq 1 30); do
  if podman exec "$container" pg_isready -U postgres >/dev/null 2>&1; then ready=1; break; fi
  sleep 1
done
[ "$ready" -eq 1 ] || { echo "Temporary PostgreSQL did not become ready" >&2; exit 1; }
podman exec "$container" createdb -U postgres temporal_visibility
podman exec "$container" mkdir /tmp/visibility
podman cp "$task_tmp/temporal-sql-tool" "$container:/tmp/temporal-sql-tool"
podman cp "$server_dir/schema/postgresql/v12/visibility/versioned/." "$container:/tmp/visibility"
if ! podman exec -e SQL_HOST=127.0.0.1 -e SQL_PORT=5432 -e SQL_USER=postgres -e SQL_PASSWORD=temporary-local-test -e SQL_PLUGIN=postgres12 -e SQL_DATABASE=temporal_visibility "$container" /tmp/temporal-sql-tool setup-schema -v 0.0 >"$task_tmp/setup.log" 2>&1; then cat "$task_tmp/setup.log"; exit 1; fi
if ! podman exec -e SQL_HOST=127.0.0.1 -e SQL_PORT=5432 -e SQL_USER=postgres -e SQL_PASSWORD=temporary-local-test -e SQL_PLUGIN=postgres12 -e SQL_DATABASE=temporal_visibility "$container" /tmp/temporal-sql-tool update-schema -d /tmp/visibility >"$task_tmp/update.log" 2>&1; then cat "$task_tmp/update.log"; exit 1; fi
exists=$(podman exec "$container" psql -U postgres -d temporal_visibility -v ON_ERROR_STOP=1 -Atc "SELECT to_regclass('public.executions_visibility') IS NOT NULL")
[ "$exists" = t ] || { echo "Visibility table was not created" >&2; exit 1; }
echo "Temporal PostgreSQL visibility schema installed and verified"
