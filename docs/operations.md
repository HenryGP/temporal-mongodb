# Deployment and operations

## Compatibility status

This plugin has no production support matrix yet. Temporal's custom datastore interface is experimental, and the versions below are development observations. The only Temporal Server release currently pinned by the repository and exercised end to end is v1.33.0 with Go 1.27.5. Store conformance and the isolated MongoDB-only server smoke passed against that version.

The full store integration suite passed against MongoDB 7.0.50 and 9.0.9 on disposable single-node replica sets; MongoDB 8.0.40 remains the primary operational baseline and also passed the suite. See the [compatibility record](compatibility.md) for exact Temporal/MongoDB pairs. Passing one patch release does not certify every patch, hosting provider, topology, or feature compatibility version in that major release. Use MongoDB's currently supported patch release and validate the managed service and driver configuration used by the deployment.

Temporal v1.32.0 is not compatible with this source: its persistence and visibility interfaces do not contain methods and request fields required by this plugin. The v1.34.0 prerelease candidate compiled and passed store integration tests, but it has not received a custom-server smoke test and is not a supported stable target. The stable v1.34.0 module was not available when checked.

## Deployment shape

For Kubernetes, see the [Kubernetes deployment path](kubernetes-deployment.md). An initial local kind deployment using Atlas Free (M0) succeeded with Temporal Server 1.33.0 and chart 1.10.0. This evaluation result does not establish a supported production topology. The remaining packaging and operational gaps are recorded in the deployment and compatibility guides.

- Build and deploy the custom `cmd/temporal-server` binary from this repository. The standard Temporal Server binary does not load this plugin by configuration alone.
- Use a MongoDB replica set or supported sharded cluster. Standalone `mongod` does not provide the transactions required by execution, namespace, history-task, matching, queue, and Nexus operations.
- Keep both Temporal persistence and visibility configured to this MongoDB plugin. They may share the same MongoDB database as in `config/development-mongodb.yaml`; use a dedicated database for each Temporal cluster and ensure `indexName` values are unique within the server configuration.
- Set the history shard count before first startup and keep it stable. Treat a change as a Temporal data migration requiring a version-specific procedure.
- Run schema initialization before starting the server. Keep server, MongoDB driver, schema, and configuration versions together as one reviewed deployment artifact.
- Use replica-set addresses reachable from every Temporal service. A local `directConnection=true` URI is for the Podman development replica set and is not a production discovery configuration.

## Security configuration

The checked-in `config/development-mongodb.yaml` is local-only and disables MongoDB authentication and TLS for the Podman replica set. Do not deploy it unchanged.

Supply a MongoDB URI through the deployment's secret manager or protected environment injection. Do not place credentials in checked-in YAML, command-line arguments, shell history, or logs. Percent-encode reserved characters in URI usernames and passwords. The Go driver accepts authentication and TLS options in the URI; see [MongoDB Go driver connection options](https://www.mongodb.com/docs/drivers/go/current/connect/specify-connection-options/) and [TLS guidance](https://www.mongodb.com/docs/drivers/go/current/security/tls/). A deployment URI can follow this shape:

```text
mongodb://<user>:<encoded-password>@mongo-a:27017,mongo-b:27017,mongo-c:27017/temporal?replicaSet=rs0&authSource=admin&tls=true&tlsCAFile=/run/secrets/mongodb-ca.pem
```

Use certificate validation. Do not set `tlsInsecure` or `tlsAllowInvalidCertificates` in production. Mount CA and client certificate files read-only when mutual TLS is required. Restrict MongoDB network access to the Temporal services and approved administration paths; do not expose MongoDB to public networks.

Separate schema administration from normal runtime where practical. The schema identity needs collection/index creation and schema metadata access. The runtime identity needs the store CRUD operations, transactions, and the collection/index metadata checks performed by the constructors. Validate a least-privilege custom role against the exact MongoDB server and topology before rollout; this repository has not yet run an authenticated/TLS deployment test. Temporal frontend authorization, service-to-service TLS, archival credentials, and host hardening remain responsibilities of the deployment and are not configured by this plugin.

## Schema migration

The current schema is version 1. Initialization upgrades the version-0 scaffold by creating required indexes and metadata, then advancing the marker. It is idempotent and can be rerun after correcting an interrupted step.

1. Review the plugin release notes and schema changes. Confirm the target Temporal and MongoDB versions in the compatibility record.
2. Stop all Temporal writers using version-0 code. Older stores do not all enforce the marker, so a rolling server upgrade across this schema transition is not safe.
3. Take and verify a restorable, point-in-time-consistent backup using the MongoDB deployment's supported snapshot/PITR procedure.
4. Run `temporal-mongodb schema-init` against the intended database with the schema administration identity. For example, in a protected deployment environment:

   ```sh
   temporal-mongodb schema-init -database "$MONGODB_DATABASE"
   ```

   Supply the URI via `MONGODB_URI` in the protected environment.

5. Confirm schema initialization succeeds, then start the new custom server binary and verify service health, workflow reads/writes, and visibility queries.

There is no automatic downgrade. To return to an earlier plugin/schema version, stop all writers and restore a verified backup into a clean database using the documented recovery process. Do not start an older server against a database upgraded to version 1.

## Backup and recovery

Use MongoDB-supported snapshots or point-in-time recovery for production. A `mongodump` taken while writes are active is not a cross-collection point-in-time guarantee. The local script `scripts/test-podman-backup.sh` is a smoke test for captured insert-only records, not a production backup procedure.

For a restore:

1. Stop all Temporal services that write to the database.
2. Restore the selected consistent backup to a clean replacement database or cluster. Keep the original data untouched until verification is complete.
3. Confirm the restored database has the expected schema marker and collections. Run schema initialization only when the backup's documented schema version requires it.
4. Start the server against the restored target and verify service health, representative workflow state/history, and visibility queries before reopening client traffic.
5. Record the backup timestamp/recovery point, restore duration, and any lost-write interval. Do not point old and new binaries at the same database during recovery.

The plugin has verified schema initialization and local logical backup/restore smoke coverage. A production PITR, replica-set disaster recovery, RPO/RTO, credential rotation, and restore-under-live-traffic procedure have not been validated here.
