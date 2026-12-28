#!/bin/sh
# Runs the MongoDB store suite against isolated replica sets for each image.
set -eu

images=${MONGODB_COMPAT_IMAGES:-'mongo:7.0 mongo:9.0'}
suffix=$(od -An -N8 -tx1 /dev/urandom | tr -d ' \n')
container="temporal-mongodb-compat-$suffix"
network="$container-net"
port=''

cleanup() {
  podman rm -f "$container" >/dev/null 2>&1 || true
  podman network rm "$network" >/dev/null 2>&1 || true
}
trap cleanup EXIT INT TERM

for image in $images; do
  podman pull "$image"
  podman network create "$network" >/dev/null
  podman run -d --name "$container" --network "$network" -p 127.0.0.1::27017 "$image" \
    mongod --replSet compatrs --bind_ip_all --wiredTigerCacheSizeGB 0.25 >/dev/null

  ready=0
  for attempt in $(seq 1 60); do
    if podman exec "$container" mongosh --quiet --eval 'quit(db.adminCommand({ping:1}).ok === 1 ? 0 : 1)' >/dev/null 2>&1; then
      ready=1
      break
    fi
    sleep 1
  done
  [ "$ready" -eq 1 ] || { echo "MongoDB did not start for $image" >&2; exit 1; }

  podman exec "$container" mongosh --quiet --eval "rs.initiate({_id:'compatrs',members:[{_id:0,host:'$container:27017'}]})" >/dev/null
  ready=0
  for attempt in $(seq 1 60); do
    if podman exec "$container" mongosh --quiet --eval 'quit(rs.status().members.some(m => m.stateStr === "PRIMARY") ? 0 : 1)' >/dev/null 2>&1; then
      ready=1
      break
    fi
    sleep 1
  done
  [ "$ready" -eq 1 ] || { echo "Replica set did not elect a primary for $image" >&2; exit 1; }

  port=$(podman port "$container" 27017/tcp | sed -n 's/.*:\([0-9][0-9]*\)$/\1/p')
  [ -n "$port" ] || { echo "Could not determine published port for $image" >&2; exit 1; }
  version=$(podman exec "$container" mongod --version | sed -n 's/^db version v//p' | head -1)
  echo "Testing $image (mongod $version) with Temporal Server module v1.33.0"
  MONGODB_TEST_URI="mongodb://127.0.0.1:$port/?replicaSet=compatrs&directConnection=true" \
    GOWORK=off mise exec -- go test -tags 'test_dep integration' -count=1 ./mongodb

  cleanup
  container="temporal-mongodb-compat-$suffix"
  network="$container-net"
done
