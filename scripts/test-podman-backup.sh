#!/bin/sh
# Exercises a logical backup and restore while isolated writes are active.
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
podman exec "$container" mongosh --quiet --eval "const c=db.getSiblingDB('$source_db').backup_seed; for(let base=0;base<50000;base+=500){const batch=[]; for(let i=base;i<base+500;i++) batch.push({_id:i,sequence:i,checksum:i*7}); c.insertMany(batch)}" >/dev/null
podman exec -d "$container" mongosh --quiet --eval "const d=db.getSiblingDB('$source_db'); d.backup_control.insertOne({_id:'started'}); const c=d.backup_live; for(let base=0;base<5000;base+=50){const batch=[]; for(let i=base;i<base+50;i++) batch.push({_id:i,sequence:i,checksum:i*3}); c.insertMany(batch); sleep(20)} d.backup_control.insertOne({_id:'done'})"
writer_started=0
for attempt in $(seq 1 30); do
  if podman exec "$container" mongosh --quiet --eval "quit(db.getSiblingDB('$source_db').backup_control.findOne({_id:'started'}) ? 0 : 1)" >/dev/null 2>&1; then writer_started=1; break; fi
  sleep 0.1
done
[ "$writer_started" -eq 1 ] || { echo "Live backup writer did not start" >&2; exit 1; }
sleep 0.05
podman exec "$container" mongodump --quiet --host 'localhost:27017' --db "$source_db" --archive="$archive"
writer_done=0
for attempt in $(seq 1 60); do
  if podman exec "$container" mongosh --quiet --eval "quit(db.getSiblingDB('$source_db').backup_control.findOne({_id:'done'}) ? 0 : 1)" >/dev/null 2>&1; then writer_done=1; break; fi
  sleep 0.1
done
[ "$writer_done" -eq 1 ] || { echo "Live backup writer did not finish" >&2; exit 1; }
podman exec "$container" mongorestore --quiet --host 'localhost:27017' --archive="$archive" --nsFrom "$source_db.*" --nsTo "$restore_db.*"
podman exec "$container" mongosh --quiet --eval "const d=db.getSiblingDB('$restore_db'); const live=d.backup_live; const seed=d.backup_seed; let bad=0; live.find().forEach(doc => { if(doc.checksum !== doc.sequence*3) bad++ }); if(d.schema_metadata.findOne({_id:'core'}).version !== 1 || d.workflow_executions.findOne({'_id.workflow_id':'wf'}).next_event_id.toString() !== '42' || !d.workflow_executions.getIndexes().some(i => i.name === 'execution_scan_order') || seed.countDocuments({}) !== 50000 || live.countDocuments({}) === 0 || bad !== 0) { quit(1) }; print('Restored schema, execution document, index, 50,000 seed records, and internally consistent live-write records verified; live records captured=' + live.countDocuments({}))"
