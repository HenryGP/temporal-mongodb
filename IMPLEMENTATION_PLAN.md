# Implementation plan

This project is a separate Go module that implements Temporal Server persistence interfaces using MongoDB. Its compatibility target is **Temporal Server v1.33.0 and Go 1.27.5**. The Temporal custom datastore interface is experimental; the pin is a development target, not a released compatibility guarantee.

The schema command initializes and upgrades MongoDB indexes and metadata. The factory exposes shard, namespace, cluster metadata, execution and history, classic and fair matching, legacy queue, Queue V2, and Nexus endpoint stores. A separate custom Temporal Server entry point and local PostgreSQL visibility configuration are available for current integration tests. An isolated local server run has exercised selected workflow and PostgreSQL visibility behavior, including recovery across a server restart. The intended deployment is MongoDB-only, so implementing and validating MongoDB visibility is required before that goal is complete.

Statuses describe the scope implemented and verified so far. Mark a milestone complete only when all of its deliverables are implemented and verified. Passing individual persistence suites is not a production-readiness claim.

## Milestones

### 1. Module, compatibility, and server entry point — In progress

The independent Go module, pinned Temporal and Go versions, local tooling, CI scaffolding, and a custom server entry point exist. The server binary builds and its MongoDB/PostgreSQL configuration parses. The pinned visibility schema installs on PostgreSQL 16.16; an isolated server run started successfully and completed a visibility-backed workflow smoke test and restart recovery.

Remaining:

- Extend server configuration, authorization, security and deployment validation beyond the local smoke test.
- Expand the [development compatibility record](docs/compatibility.md) to additional versions and deployment configurations as results become available.
- Confirm upgrades across the experimental custom persistence interface and document configuration and deployment.

### 2. MongoDB connection and schema management — In progress

The factory validates basic configuration and manages MongoDB clients. Schema initialization upgrades the version `0` scaffold to version `1` after preparing namespace metadata and indexes for history, matching, execution records, replication DLQ, legacy queues, and Queue V2. Upgrade from an existing version `0` database, retry after a failed step, and concurrent initialization are tested. The local development setup uses a Podman MongoDB replica set. Store constructors check schema and transaction-capable topology before returning the transactional stores.

Remaining:

- Test backup/restore and rolling compatibility; version 1 currently requires stopping older writers, and downgrade requires restoring a backup.
- Validate connection and topology behavior, transaction configuration, credentials, timeouts, failure reporting, and index access patterns under supported deployments.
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

Temporal's shared history, execution mutable-state, history-task, shard, namespace, cluster metadata, matching, legacy queue, Queue V2 and Nexus suites pass through the factory, with backend-specific cases excluded where applicable. An isolated custom server with MongoDB core persistence and PostgreSQL visibility passed workflow completion, an activity retry, timer, signal, continue-as-new, workflow failure, visibility query, and recovery after a server restart. A separate two-cluster test replicated a global namespace and workflow histories, failed the namespace over, resumed a waiting workflow on the second cluster, and observed completion replicate back to the first. The same test injected known namespace and history tasks into the standby DLQs and verified server admin read and purge operations. Test-only fault injection verified that failure-generated namespace DLQ tasks and history DLQ tasks could be merged and recovered with the default history DLQ V2. A separate legacy history DLQ run also passed with transition history disabled. These results do not establish production readiness.

Remaining:

- Expand failure and concurrency coverage beyond upstream store suites, and track exact versions and results.
- Expand end-to-end workflows and recovery coverage beyond the initial smoke and restart cases, including larger histories, multiple workers and interrupted operations.
- Expand namespace and history replication failure scenarios, including repeated failures, pagination, and recovery under load. An isolated run exposed a Temporal v1.33 legacy history DLQ read panic for versioned-transition tasks when legacy DLQ is forced while transition history is enabled; the default DLQ V2 failure-and-merge case passed.
- Run additional Temporal Server tests only when authorized; store-level tests do not require starting one.

### 9. Operational validation — In progress

An isolated three-node Podman MongoDB 8.0.40 replica set passed a primary stepdown test: an execution mutation succeeded after election, its state remained readable, and a stale shard range was rejected. A quiescent logical backup and restore preserved a schema marker, an execution record and its index. One repeat of the three-node test exhausted the 2 GiB Podman machine and stopped the development MongoDB container; it was restarted and the full integration suite passed afterward. The failover script now checks for additional Podman memory before starting containers. A local mutation microbenchmark measured approximately 3.42 ms per operation with one writer on an Apple M4. A four-writer synthetic comparison achieved about 282 operations/second with a shared shard versus 872 operations/second across separate shards; these are not representative workload or capacity results. These checks do not validate all failure modes or workloads.

Remaining:

- Expand primary failover testing to interrupted and ambiguous commits, network interruption, retries, ownership transfer and recovery under load.
- Measure throughput, latency, transaction contention, index performance, document sizes and growth under representative workloads.
- Expand backup and restore testing to live workloads and complete migration and rolling-compatibility validation; document recovery procedures and operational limits.
- Publish reproducible compatibility results before describing a release as production-ready.

### 10. MongoDB visibility — Required, not started

Current server integration tests use PostgreSQL visibility, but the intended deployment keeps both Temporal persistence and visibility in MongoDB. PostgreSQL is test infrastructure only and does not satisfy the MongoDB-only deployment goal.

Remaining:

- Design collections, indexes and representation of search attributes, ordering and pagination.
- Implement visibility writes, filtering, counts and supported queries; handle schema and index lifecycle.
- Wire the MongoDB visibility factory into the custom Temporal Server and provide a MongoDB-only example configuration and schema initialization path.
- Run applicable conformance tests and end-to-end workflows using MongoDB visibility, and evaluate correctness, limits and performance before declaring the MongoDB-only deployment goal complete.

## Recommended remaining sequence

1. Expand concurrency, failure, migration and recovery coverage across the factory stores.
2. Complete failover, load, backup/restore and rolling-upgrade validation; publish reproducible compatibility results and operational guidance.
3. Expand authorized server-level workflow and replication testing, including failure recovery and both DLQ paths.
4. Design and implement MongoDB visibility, wire it into the custom server, and run the complete workflow and visibility test set without PostgreSQL.

## Engineering principles

Preserve Temporal's conditional update and error semantics. Validate transaction isolation and fencing under failover. Store protobuf data and encoding information consistently with upstream contracts. Review MongoDB document limits and index access patterns. Keep schema upgrades versioned and test old and new binaries together where rolling upgrades are supported.

Reuse applicable upstream persistence test suites and retain license notices for copied material. Maintain CI against the pinned server version and track changes to the experimental interfaces. Treat release and database migration compatibility as explicit deliverables.

## Recorded local test environment

On 2026-12-28, store-level suites were run with Temporal Server module v1.33.0, Go 1.27.5, MongoDB 8.0.40 and a single-node Podman replica set. The custom server binary and local configuration build and parse. The pinned PostgreSQL visibility schema was installed on PostgreSQL 16.16, and the isolated server smoke, restart recovery, two-cluster namespace failover, bidirectional history replication, synthetic DLQ admin read/purge, and failure-generated namespace and history DLQ merge/recovery checks passed with MongoDB 8.0.40 and PostgreSQL visibility. This is a development test record, not a supported-version matrix or production-readiness claim.
