# Implementation plan

This project is a separate Go module that implements Temporal Server persistence interfaces using MongoDB. Its compatibility target is **Temporal Server v1.33.0 and Go 1.27.5**. The Temporal custom datastore interface is experimental; the pin is a development target, not a released compatibility guarantee.

The schema command initializes and upgrades MongoDB indexes and metadata. The custom factories expose shard, namespace, cluster metadata, execution and history, classic and fair matching, legacy queue, Queue V2, Nexus endpoint, and workflow visibility stores. The custom Temporal Server entry point and local integration configuration use MongoDB for both persistence and visibility. Isolated server tests exercise workflows, visibility, restart recovery, cross-cluster replication, failover, and DLQ recovery. Broader failure and operational validation remains in progress.

Statuses describe the scope implemented and verified so far. Mark a milestone complete only when all of its deliverables are implemented and verified. Passing individual persistence suites is not a production-readiness claim.

## Milestones

### 1. Module, compatibility, and server entry point — In progress

The independent Go module, pinned Temporal and Go versions, local tooling, CI scaffolding, and a custom server entry point exist. The server binary builds and its MongoDB-only configuration parses. `scripts/build-temporal-server.sh` now builds that entry point against a separate local Temporal source checkout through a temporary Go workspace; the v1.33.0 source build completed successfully. The custom entry point now checks namespaces after frontend startup and registers `default` with 72-hour retention when only Temporal's internal system namespace exists; the implementation compiles, but this bootstrap behavior has not yet been exercised in a live server run. An isolated server run completed workflow and visibility checks and recovered a workflow after a server restart. Temporal v1.33.0/Go 1.27.5 is the only stable end-to-end compatibility anchor. MongoDB 7.0.50 and 9.0.9 now pass the MongoDB store integration suite in addition to the v1.33.0/MongoDB 8.0.40 baseline. A v1.32.0 compile check with its matching Temporal API/SDK dependencies failed because that server version lacks interfaces and request fields required by this implementation. The published v1.34.0 prerelease candidate compiles and passes the MongoDB store suite against MongoDB 8.0.40; the stable v1.34.0 module was not available from the Go module proxy on 2026-12-28, and no server-level candidate test was run.

Remaining:

- Extend server configuration, authorization, security and deployment validation beyond the local smoke test.
- Exercise and publish a versioned OCI image for `cmd/temporal-server`; `Dockerfile.server` and `make server-image` package both the server and schema initializer in a non-root image. The image now builds locally with Podman, and CI/tagged-release workflows build and scan it; it has not been published, pinned by release digest, or run in Kubernetes.
- Kubernetes packaging now uses a reproducible, checksum-pinned patch for upstream Temporal chart 1.10.0, with MongoDB persistence and visibility values, a matching schema Job, namespace Job configuration, and render checks in CI. On 2027-01-01, the chart deployed Temporal v1.33.0 to the Podman-backed kind cluster with Atlas Free (M0) as the backing database. Helm reported the release deployed, and the frontend, history, matching, worker, and admin-tools deployments were ready. The operator reports successful functional checks. The exact workflow scenarios and Atlas server patch version were not captured; see the [Helm implementation plan](docs/kubernetes-implementation-plan.md) and [compatibility record](docs/compatibility.md).
- Expand Kubernetes validation to disruption behavior, upgrades, least-privilege database roles, and production-oriented security before recommending a production topology.
- Expand the [development compatibility record](docs/compatibility.md) with detailed workflow scenarios from Kubernetes and a custom-server smoke when Temporal v1.34.0 is stable.
- Confirm upgrades across the experimental custom persistence interface and document configuration and deployment.

### 2. MongoDB connection and schema management — In progress

The factory validates basic configuration and manages MongoDB clients. Schema initialization upgrades the version `0` scaffold to version `1` after preparing namespace metadata and indexes for history, matching, execution records, replication DLQ, legacy queues, and Queue V2. Upgrade from an existing version `0` database, retry after a failed step, and concurrent initialization are tested. The local development setup uses a Podman MongoDB replica set. Store integration suites pass with MongoDB 7.0.50, 8.0.40 and 9.0.9 on single-node replica sets; failover has been exercised on three-node MongoDB 8.0.40. Store constructors check schema and transaction-capable topology before returning the transactional stores.

Remaining:

- Test backup/restore and rolling compatibility; version 1 currently requires stopping older writers, and downgrade requires restoring a backup.
- An Atlas Free (M0) deployment using Atlas credentials and TLS completed successfully in Kubernetes. Validate least-privilege roles, other managed-service topologies, transaction configuration, timeouts, failure reporting, and index access patterns. The remaining version-matrix tests use unauthenticated local replica sets.
- Test MongoDB document and transaction limits for all relevant operations and document supported limits.

### 3. Shard, namespace, and cluster metadata — In progress

The stores are wired into the factory and have focused local MongoDB integration tests. Temporal v1.33 shard, namespace and cluster metadata suites pass through the factory; Cassandra-specific namespace behavior is excluded. Shard and cluster metadata constructors check the schema marker and topology; namespace construction also checks its unique name index and notification counter.

Remaining:

- Verify ownership fencing across all dependent writes, concurrent metadata updates, membership expiry, failover, and partial failures.
- Complete any missing schema readiness checks and document validated behavior.

### 4. Workflow history — In progress

History node append, deletion and ordered reads, branch metadata, forking, tree lookup, transactional branch deletion and paginated listing are implemented. The local history integration tests and Temporal v1.33 `HistoryV2PersistenceSuite` and history-events suite pass through the factory. Initial history appends through workflow creation have focused success, failure, rollback and retry tests.

Remaining:

- Validate concurrent branch operations, ambiguous outcomes and failure recovery, including the boundary where history is appended before workflow creation commits.
- Verify history cleanup and document the handling of orphaned history after failed creation.

### 5. Workflow execution and history tasks — In progress

Workflow creation, mutation, conflict resolution, snapshot replacement, reads, scanning and deletion are wired through the execution store. History task operations and the separate replication DLQ are included. Shard-fenced transactions apply execution changes, current-run changes, components, tasks and optional new runs together; history appends precede those transactions.

Temporal v1.33 mutable-state and history-task suites pass through the factory. The upstream scan case is Cassandra-specific and skipped; focused MongoDB tests cover pagination and replication DLQ boundaries. Focused tests also cover conditional rollback, ownership fencing, buffered-event ordering, creation conflicts, oversized components, history append and retry, and an injected unknown commit result when the optional failpoint server is configured.

Remaining:

- Expand mutation, conflict resolution, deletion and DLQ verification for concurrent operations, ownership transfer, retries, ambiguous commits, and transaction limits.
- Validate orphaned history handling and recovery across failed execution transactions.
- Verify failover and representative load before describing execution persistence as production-ready.

### 6. Matching tasks — Complete for the pinned persistence contract

Classic and fair stores are wired through the factory, with separate queue and task collections and shared versioned queue user data. Factory construction checks required schema and transaction support. The shared Temporal v1.33 queue metadata, classic task, fair task and user-data suites pass through the factory. Focused tests cover range fencing, failed-batch rollback, pagination, user-data conflicts, build ID mappings and schema readiness.

Broader database failover and load validation remains in milestone 9; completion of this milestone does not establish production readiness.

### 7. Queues and Nexus — In progress

Legacy system queues and their namespace dead-letter queues, Queue V2, and Nexus endpoints are wired into the factory. Temporal's shared legacy queue, Queue V2 and Nexus suites pass locally through the factory. Focused legacy queue tests cover message and deletion boundaries, versioned acknowledgments, queue isolation, transaction rollback, and an injected unknown commit result. Legacy queue message IDs use a persisted high-water mark and remain monotonic after deletion.

Remaining:

- Include these stores in the failover, load and migration validation under milestone 9.

### 8. Persistence conformance and workflows — In progress

Temporal's shared history, execution mutable-state, history-task, shard, namespace, cluster metadata, matching, legacy queue, Queue V2 and Nexus suites pass through the factory, with backend-specific cases excluded where applicable. An isolated custom server with MongoDB core persistence and visibility passed workflow completion, an activity retry, timer, signal, continue-as-new, workflow failure, visibility query, and recovery after a server restart. An upstream `samples-go` Hello World worker and starter (commit `3e0f136`, Go SDK v1.53.0) also ran against the custom v1.33.0 server using a disposable MongoDB 8.0.40 database and a registered `default` Namespace. A separate two-cluster test replicated a global namespace and workflow histories, failed the namespace over, resumed a waiting workflow on the second cluster, and observed completion replicate back to the first. The same test injected known namespace and history tasks into the standby DLQs and verified server admin read and purge operations. Test-only fault injection verified that failure-generated namespace DLQ tasks and history DLQ tasks could be merged and recovered with the default history DLQ V2. A separate legacy history DLQ run also passed with transition history disabled. These results do not establish production readiness or compatibility with every upstream Go SDK sample.

Remaining:

- Expand failure and concurrency coverage beyond upstream store suites, and track exact versions and results.
- Expand end-to-end workflows and recovery coverage beyond the initial smoke and restart cases, including larger histories, multiple workers and interrupted operations.
- Expand namespace and history replication failure scenarios, including repeated failures, pagination, and recovery under load. An isolated run exposed a Temporal v1.33 legacy history DLQ read panic for versioned-transition tasks when legacy DLQ is forced while transition history is enabled; the default DLQ V2 failure-and-merge case passed.
- Run additional Temporal Server tests only when authorized; store-level tests do not require starting one.

### 9. Operational validation — In progress

Two isolated three-node Podman MongoDB 8.0.40 runs passed primary stepdown while 12 workers issued 50 conditional visibility upserts each; all final versions were readable after election. A failCommand-injected visibility write-concern error was followed by idempotent replay and a single-record check. During the active visibility load, the execution store received an injected `UnknownTransactionCommitResult`; the primary was stepped down with commit retry in flight, and the transaction completed with at least two commit attempts. Both runs also confirmed a workflow mutation and stale shard-range fencing after primary change. A live-write logical backup/restore smoke preserved the schema marker, execution record and index, 50,000 seed records, and checksums for 800 records written while `mongodump` ran. This validates structural consistency of captured insert-only records, not a point-in-time recovery guarantee. The Podman machine was reconfigured to 4 GiB after an earlier 2 GiB memory limit interrupted a three-node test; the failover script checks configured machine memory before starting containers. A local mutation microbenchmark measured approximately 3.42 ms per operation with one writer on an Apple M4. A four-writer synthetic comparison achieved about 282 operations/second with a shared shard versus 872 operations/second across separate shards; these are not representative workload or capacity results. Visibility measurements on a 10,000-document fixture found that ordered listing examined 10,000 keys/documents, exact custom keyword lookup examined 100 for 100 matches, and case-insensitive text regex examined all 10,000 for 100 matches. Adding 1,000 records increased reported collection data from 4.15 MB to 4.51 MB and index storage from 2.53 MB to 3.87 MB. Visibility list/count measured 1.06/0.90 ms per operation on the same local setup. These are small synthetic observations, not production capacity results. Repeated elections, network partitions, node restart/recovery under sustained load, ownership transfer, and rolling compatibility remain unverified.

Remaining:

- Expand primary failover testing to repeated elections, network partitions, node restart/recovery under sustained load, ownership transfer and broader transaction contention.
- Expand throughput, latency, transaction contention, index performance, document sizes and growth measurements to representative production-shaped workloads.
- Complete migration and rolling-compatibility validation; version 1 currently requires stopping older writers, and downgrade requires restoring a consistent backup. Document recovery procedures and operational limits.
- Publish reproducible compatibility results before describing a release as production-ready.

### 10. MongoDB visibility — In progress

MongoDB visibility is implemented and wired through Temporal's `VisibilityStoreFactory` in the custom server. Visibility records, typed search attributes, filtering, listing, keyset pagination, counts, grouping, admin list/count, and CHASM list/count operations use a MongoDB collection. Schema initialization creates the unique execution, ordered listing, and wildcard search-attribute indexes. Repeated Podman integration tests cover keyword and keyword-list operators, analyzed text matching, datetime, numeric and boolean comparisons, custom and mapped attributes, null checks, system fields, pagination during concurrent inserts, concurrent version-conditional upserts, grouped counts, admin queries, and CHASM queries. PostgreSQL visibility remains only in the earlier recorded test run; the current local configuration and scripts use MongoDB for all persistence.

Verified operational measurements:

- On a 10,000-document MongoDB 8.0.40 fixture, the default ordered namespace listing used `visibility_execution_order` and examined 10,000 keys/documents. Exact `Keyword01` equality used the wildcard index and examined 100 keys/documents for 100 returned rows. Case-insensitive `Text01` regex examined all 10,000 rows to return 100 matches; the wildcard index did not make this analyzed text pattern selective.
- Inserting 1,000 visibility records with custom search attributes increased reported collection data from 4.15 MB to 4.51 MB and total index storage from 2.53 MB to 3.87 MB.
- The 10,000-record list/count microbenchmark measured about 1.06/0.90 ms per operation. These local fixture results are not representative capacity measurements.
- Failover with concurrent visibility conditional updates and an ambiguous execution transaction commit is covered in milestone 9.

Remaining:

- Expand measurements to production-shaped data and query mixes, and evaluate the full-namespace text regex scan cost.
- Validate visibility during node restart/recovery under sustained load and rolling upgrades before declaring it production-ready. Rolling compatibility remains unverified; stop version-0 writers before upgrading to schema version 1.

## Recommended remaining sequence

1. Expand concurrency, failure, migration and recovery coverage across the factory stores.
2. Package the custom server and schema initializer for publication, then expand the successful Atlas-backed Kubernetes evaluation to role disruption, recovery, and upgrade checks; follow the [Helm deployment implementation plan](docs/kubernetes-implementation-plan.md) and [Kubernetes deployment guide](docs/kubernetes-deployment.md).
3. Expand deployment validation beyond the successful Atlas Free (M0) authenticated/TLS evaluation to least-privilege roles and additional managed replica-set topologies; keep the [operations guide](docs/operations.md) and compatibility record current.
4. Recheck Temporal compatibility when v1.34.0 is stable and run the custom-server workflow smoke against it; v1.32.0 lacks required persistence/visibility APIs.
5. Validate node restart under sustained load, network partitions, ownership transfer, rolling compatibility and production-shaped capacity before describing the plugin as production-ready.

## Engineering principles

Preserve Temporal's conditional update and error semantics. Validate transaction isolation and fencing under failover. Store protobuf data and encoding information consistently with upstream contracts. Review MongoDB document limits and index access patterns. Keep schema upgrades versioned and test old and new binaries together where rolling upgrades are supported.

Reuse applicable upstream persistence test suites and retain license notices for copied material. Maintain CI against the pinned server version and track changes to the experimental interfaces. Treat release and database migration compatibility as explicit deliverables.

## Recorded local test environment

On 2026-12-28, store-level suites were run with Temporal Server module v1.33.0, Go 1.27.5, MongoDB 8.0.40 and a single-node Podman replica set. The custom server binary and MongoDB-only configuration build and parse. A MongoDB-only isolated server smoke passed workflow completion/failure, visibility queries, and restart recovery. A separate two-cluster run passed namespace failover, bidirectional history replication, synthetic DLQ admin read/purge, and failure-generated namespace and history DLQ merge/recovery. Visibility query conformance tests passed five repeated runs against the replica set, including concurrent pagination inserts and version-conditional upserts. The earlier PostgreSQL visibility smoke is retained in the compatibility record as a historical test. These are development results, not a supported-version matrix or production-readiness claim.
