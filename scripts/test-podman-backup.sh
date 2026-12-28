#!/bin/sh
# Exercises quiescent logical backup and restore on uniquely named temporary databases.
set -eu
container=${MONGODB_CONTAINER:-temporal-mongodb_mongodb_1}
suffix=$(od -An -N12 -tx1 /dev/urandom | tr -d ' \n')
source_db="temporal_backup_$suffix"
restore_db="temporal_restore_$suffix"
archive="/tmp/temporal-backup-$suffix.archive"
# Refuse to touch an existing database if a generated name happens to collide.
podman exec "$container" mongosh --quiet --eval "const names=db.adminCommand({listDatabases:1,nameOnly:true}).databases.map(d=>d.name); quit(names.includes('$source_db') || names.includes('$restore_db') ? 1 : 0)"
cleanup() {
  podman exec "$container" mongosh --quiet --eval "db.getSiblingDB('$source_db').dropDatabase(); db.getSiblingDB('$restore_db').dropDatabase()" >/dev/null 2>&1 || true
  podman exec "$container" rm -f "$archive" >/dev/null 2>&1 || true
}
trap cleanup EXIT INT TERM
MONGODB_URI=${MONGODB_URI:-'mongodb://localhost:27017/?replicaSet=rs0&directConnection=true'} \
  GOWORK=off mise exec -- go run ./cmd/temporal-mongodb schema-init -database "$source_db"
podman exec "$container" mongosh --quiet --eval "db.getSiblingDB('$source_db').workflow_executions.insertOne({_id:{shard_id:1,namespace_id:'ns',workflow_id:'wf',run_id:'run'},next_event_id:NumberLong(42)})" >/dev/null
podman exec "$container" mongodump --quiet --host 'localhost:27017' --db "$source_db" --archive="$archive"
podman exec "$container" mongorestore --quiet --host 'localhost:27017' --archive="$archive" --nsFrom "$source_db.*" --nsTo "$restore_db.*"
podman exec "$container" mongosh --quiet --eval "const d=db.getSiblingDB('$restore_db'); if(d.schema_metadata.findOne({_id:'core'}).version !== 1 || d.workflow_executions.findOne({'_id.workflow_id':'wf'}).next_event_id.toString() !== '42' || !d.workflow_executions.getIndexes().some(i => i.name === 'execution_scan_order')) { quit(1) }; print('Restored schema, execution document, and index verified')"
