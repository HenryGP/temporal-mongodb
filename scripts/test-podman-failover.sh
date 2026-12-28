#!/bin/sh
set -eu
# Avoid exhausting a small Podman VM and interrupting unrelated containers.
machine_memory_mib=$(podman machine inspect --format '{{.Resources.Memory}}' 2>/dev/null || true)
if [ -n "$machine_memory_mib" ]; then
  enough_memory=0
  [ "$machine_memory_mib" -ge 4096 ] && enough_memory=1
else
  memory_bytes=$(podman info --format '{{.Host.MemTotal}}')
  enough_memory=0
  [ "$memory_bytes" -ge 4000000000 ] && enough_memory=1
fi
if [ "$enough_memory" -ne 1 ]; then
  echo "The isolated failover test requires at least 4 GiB assigned to Podman." >&2
  exit 1
fi
# Creates and destroys only this script's temporary replica set and database.
task_tmp=$(mktemp -d "${TMPDIR:-/tmp}/temporal-failover.XXXXXX")
suffix=$(od -An -N12 -tx1 /dev/urandom | tr -d ' \n')
prefix="temporal-failover-$suffix"
network="$prefix-net"
node0="$prefix-0"
node1="$prefix-1"
node2="$prefix-2"
for node in "$node0" "$node1" "$node2"; do
  if podman container exists "$node"; then rm -rf "$task_tmp"; echo "Temporary container name already exists" >&2; exit 1; fi
done
if podman network exists "$network"; then rm -rf "$task_tmp"; echo "Temporary network name already exists" >&2; exit 1; fi
cleanup() {
  podman rm -f "$node0" "$node1" "$node2" >/dev/null 2>&1 || true
  podman network rm "$network" >/dev/null 2>&1 || true
  rm -rf "$task_tmp"
}
trap cleanup EXIT INT TERM
arch=$(podman info --format '{{.Host.Arch}}')
GOOS=linux GOARCH="$arch" CGO_ENABLED=0 GOWORK=off mise exec -- go test -c -tags 'test_dep integration' -o "$task_tmp/failover.test" ./mongodb
podman network create "$network" >/dev/null
for node in "$node0" "$node1" "$node2"; do
  podman run -d --name "$node" --network "$network" mongo:8.0 mongod --replSet testrs --bind_ip_all --wiredTigerCacheSizeGB 0.25 --setParameter diagnosticDataCollectionEnabled=false --setParameter enableTestCommands=1 >/dev/null
done
for node in "$node0" "$node1" "$node2"; do
  ready=0
  for attempt in $(seq 1 30); do
    if podman exec "$node" mongosh --quiet --eval 'quit(db.adminCommand({ping:1}).ok === 1 ? 0 : 1)' >/dev/null 2>&1; then ready=1; break; fi
    sleep 1
  done
  [ "$ready" -eq 1 ] || { echo "MongoDB node did not become ready: $node" >&2; exit 1; }
done
podman exec "$node0" mongosh --quiet --eval "rs.initiate({_id:'testrs',members:[{_id:0,host:'$node0:27017'},{_id:1,host:'$node1:27017'},{_id:2,host:'$node2:27017'}]})" >/dev/null
ready=0
for attempt in $(seq 1 40); do
  if podman exec "$node0" mongosh --quiet --eval 'quit(rs.status().members.filter(m => m.stateStr === "PRIMARY").length === 1 && rs.status().members.filter(m => m.stateStr === "SECONDARY").length === 2 ? 0 : 1)' >/dev/null 2>&1; then ready=1; break; fi
  sleep 1
done
[ "$ready" -eq 1 ] || { echo "Replica set did not elect a primary with two secondaries" >&2; exit 1; }
podman cp "$task_tmp/failover.test" "$node0:/tmp/failover.test"
failover_uri="mongodb://$node0:27017,$node1:27017,$node2:27017/?replicaSet=testrs"
podman exec -e "MONGODB_FAILOVER_TEST_URI=$failover_uri" -e "MONGODB_FAILPOINT_TEST_URI=$failover_uri" "$node0" /tmp/failover.test -test.run '^(TestMongoPrimaryFailover|TestCreateWorkflowUnknownCommitResult)$' -test.v -test.timeout 180s
