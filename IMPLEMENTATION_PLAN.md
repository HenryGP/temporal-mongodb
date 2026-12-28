# Implementation plan

This project is a separate Go module that implements Temporal Server persistence interfaces using MongoDB. Its compatibility target is **Temporal Server v1.33.0 and Go 1.27.5**. The Temporal custom datastore interface is experimental; the pin is a development target, not a released compatibility guarantee.

The executable initializes the MongoDB schema marker and indexes. It does **not** start Temporal Server. The factory exposes shard, namespace, cluster metadata, classic and fair matching, legacy queue, Queue V2, and Nexus endpoint stores. **The execution store is not available through the factory**, so the plugin cannot yet back a complete Temporal Server. The planned first server integration uses MongoDB for core persistence and PostgreSQL for visibility; MongoDB visibility is a separate milestone.

Statuses describe the scope implemented and verified so far. Mark a milestone complete only when all of its deliverables are implemented and verified. Passing individual persistence suites is not a production-readiness claim.

## Milestones

### 1. Module, compatibility, and server entry point — In progress

The independent Go module, pinned Temporal and Go versions, build, local tooling, and CI scaffolding exist. Documentation describes the intended custom factory integration.

Remaining:

- Build a custom Temporal Server entry point that injects the MongoDB factory and provide usable server configuration, including PostgreSQL visibility.
- Establish and publish a compatibility matrix for Temporal, Go, MongoDB, and visibility versions, backed by test results.
- Confirm upgrades across the experimental custom persistence interface and document configuration and deployment.

### 2. MongoDB connection and schema management — In progress

The factory validates basic configuration and manages MongoDB clients. Schema initialization creates the version `0` marker, namespace metadata and index, and indexes for implemented and in-progress stores, including history, matching, execution records, legacy queues, and Queue V2. The local development setup uses a Podman MongoDB replica set. Several constructors check schema and transaction-capable topology before returning a store.

Remaining:

- Complete execution-store schema, index definitions and readiness checks as its operations are implemented.
- Replace the version `0` scaffold with versioned, repeatable migrations and test upgrades from existing databases. Define downgrade and recovery policy.
- Validate connection and topology behavior, transaction configuration, credentials, timeouts, failure reporting, and index access patterns under supported deployments.
- Test MongoDB document and transaction limits for all relevant operations and document supported limits.

### 3. Shard, namespace, and cluster metadata — In progress

Initial stores are wired into the factory and have focused local MongoDB integration tests. Namespace construction checks schema readiness, a unique name index, its notification counter, and a transaction-capable topology.

Remaining:

- Run the applicable Temporal v1.33 persistence suites for each store through the factory and resolve failures.
- Verify ownership fencing across all dependent writes, concurrent metadata updates, membership expiry, failover, and partial failures.
- Complete any missing schema readiness checks and document validated behavior.

### 4. Workflow history — In progress

History node append, deletion and ordered reads, branch metadata, forking, tree lookup, transactional branch deletion and paginated listing are implemented. The local history integration tests and Temporal v1.33 `HistoryV2PersistenceSuite` pass through a **test-only adapter**. Initial history appends through workflow creation have focused success, failure, rollback and retry tests.

Remaining:

- Connect history operations to the complete execution store and run the applicable suite through its actual factory constructor.
- Validate concurrent branch operations, ambiguous outcomes and failure recovery, including the boundary where history is appended before workflow creation commits.
- Verify history cleanup and document the handling of orphaned history after failed creation.

### 5. Workflow execution and history tasks — In progress

Initial workflow creation, mutation, execution and current-run reads, and execution and conditional current-run deletion are implemented internally. Mutation checks the current run and workflow condition, and atomically applies mutable-state components, buffered events, tasks, and an optional new run under the shard fence; history appends precede that transaction. Creation checks the current-run mode and shard range and writes the snapshot, current record and initial tasks in a transaction; history appends precede that transaction. Mutable-state components are stored separately. Initial history task insertion, ordered reads and completion methods exist, with fenced insertion.

Focused tests cover creation modes, duplicate-run conflicts, competing creates, ownership changes, snapshot components and oversized BSON rejection, history append and rollback, and an injected unknown commit result. Eight selected upstream creation cases, eleven update cases, and four deletion cases pass through a **test-only adapter**. A focused mutation test covers conditional rollback, ownership fencing, and buffered-event ordering and clearing. The complete execution store is not exposed by the factory.

Remaining:

- Expand mutation verification for concurrent updates, failure and retry outcomes, task rollback, all component types, and history append boundaries; run the full upstream suites through the factory once available.
- Implement conflict resolution and workflow reset, including the relevant current, reset and new-run combinations and conditions.
- Implement set and scan operations, including ordering, pagination and conditional behavior, and complete deletion failure and concurrency coverage.
- Implement the execution store's replication dead-letter queue: put, read, delete, range delete and empty checks. This is separate from the legacy namespace queue's DLQ.
- Complete the `ExecutionStore` implementation, assemble the existing history and task methods, verify its schema and wire `NewExecutionStore` through the factory.
- Run all applicable upstream execution, mutable-state, history and history-task suites through the factory. Test conditional failures, duplicate runs, ownership transfer, retries, ambiguous commits, large state and transaction limits.

### 6. Matching tasks — Complete for the pinned persistence contract

Classic and fair stores are wired through the factory, with separate queue and task collections and shared versioned queue user data. Factory construction checks required schema and transaction support. The shared Temporal v1.33 queue metadata, classic task, fair task and user-data suites pass through the factory. Focused tests cover range fencing, failed-batch rollback, pagination, user-data conflicts, build ID mappings and schema readiness.

Broader database failover and load validation remains in milestone 9; completion of this milestone does not establish production readiness.

### 7. Queues and Nexus — In progress

Legacy system queues and their namespace dead-letter queues, Queue V2, and Nexus endpoints are wired into the factory. Temporal's shared legacy queue, Queue V2 and Nexus suites pass locally through the factory. Focused legacy queue tests cover message and deletion boundaries, versioned acknowledgments, queue isolation, transaction rollback, and an injected unknown commit result. Legacy queue message IDs use a persisted high-water mark and remain monotonic after deletion.

Remaining:

- Complete the execution store's separate replication dead-letter queue under milestone 5.
- Include these stores in the failover, load and migration validation under milestone 9.

### 8. Persistence conformance and workflows — In progress

Temporal's shared history suite and selected execution creation, update, and deletion cases pass through test-only adapters. The matching, legacy queue, Queue V2 and Nexus suites pass through the factory. These results validate specific interfaces and do not establish end-to-end server compatibility.

Remaining:

- Run the remaining applicable shard, namespace, cluster metadata and complete execution persistence suites through the factory; track the exact versions and results.
- Once the complete execution store and custom server are ready, test workflow starts and completions, activities, timers, signals, continue-as-new, failures, retries and restart recovery.
- Exercise namespace replication and both relevant DLQ paths across their intended workflows.
- Run a Temporal Server only when authorized; current development and store-level tests do not require starting one.

### 9. Operational validation — Not started

Remaining:

- Test MongoDB primary failover, interrupted and ambiguous commits, network interruption, retries, ownership transfer and recovery under load.
- Measure throughput, latency, transaction contention, index performance, document sizes and growth under representative workloads.
- Test backup, restore, schema migrations and rolling compatibility; document recovery procedures and operational limits.
- Publish reproducible compatibility results before describing a release as production-ready.

### 10. MongoDB visibility — Not started

PostgreSQL visibility is the planned first integration; MongoDB visibility is a separate deliverable.

Remaining:

- Design collections, indexes and representation of search attributes, ordering and pagination.
- Implement visibility writes, filtering, counts and supported queries; handle schema and index lifecycle.
- Run applicable conformance tests and evaluate correctness, limits and performance before declaring MongoDB visibility supported.

## Recommended remaining sequence

1. Expand execution-store mutation and conditional-update verification against Temporal's contracts.
2. Implement conflict resolution, reset, set, scanning and the execution replication DLQ.
3. Assemble and expose the execution store, add schema readiness, and run the full applicable execution and history persistence suites through the factory.
4. Complete conformance and failure coverage for shard, namespace and cluster metadata, and finish versioned schema migrations.
5. Build the custom Temporal Server entry point and configuration with PostgreSQL visibility.
6. When authorized to run Temporal Server, perform end-to-end workflow and replication tests.
7. Complete failover, load, backup/restore and rolling-upgrade validation; publish the compatibility matrix and operational guidance.
8. Design and implement MongoDB visibility if it is required for the intended release.

## Engineering principles

Preserve Temporal's conditional update and error semantics. Validate transaction isolation and fencing under failover. Store protobuf data and encoding information consistently with upstream contracts. Review MongoDB document limits and index access patterns. Keep schema upgrades versioned and test old and new binaries together where rolling upgrades are supported.

Reuse applicable upstream persistence test suites and retain license notices for copied material. Maintain CI against the pinned server version and track changes to the experimental interfaces. Treat release and database migration compatibility as explicit deliverables.
