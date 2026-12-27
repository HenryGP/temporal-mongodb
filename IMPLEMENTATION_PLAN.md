# Implementation plan

The goal is an independent Go module implementing Temporal Server's custom persistence interfaces using MongoDB. The current executable initializes a schema version marker; it does not start Temporal. Initial shard, namespace, cluster metadata, and Queue V2 stores are wired into the factory; the remaining stores are not implemented. The planned integration is a custom Temporal Server binary that injects the datastore factory. Initial development will use PostgreSQL for visibility while MongoDB visibility is evaluated separately. Temporal's custom factory is experimental, so compatibility must be established for each supported Temporal release. The initial compatibility anchor is Temporal Server v1.33.0, which requires Go 1.27.5.

## Milestones

Statuses describe completed and outstanding work; they are not compatibility claims. Mark a milestone complete only when all its deliverables are implemented and verified.

1. **Module, compatibility, and server entry point — In progress.** The module, pinned Temporal and Go versions, build, and CI scaffolding exist. A compatibility matrix, custom Temporal Server entry point, and working server configuration remain.
2. **MongoDB connection and schema management — In progress.** The factory creates and closes MongoDB clients, validates basic configuration, and schema initialization creates a version `0` marker, the namespace name index and notification counter, and history and Queue V2 indexes. Local development uses a Podman replica set. Other store-specific indexes, versioned migrations, broader transaction testing, and connectivity validation remain.
3. **Shard, namespace, and cluster metadata — In progress.** Initial shard, namespace, and cluster metadata stores are wired into the factory and have focused local MongoDB integration tests. Namespace construction verifies schema readiness and transaction-capable topology. Upstream persistence conformance, ownership fencing across related writes, failover, and failure testing remain.
4. **Workflow history — In progress.** History node append, deletion, and ordered reads store branch metadata separately and use a transaction for a new branch's first node. Forking, tree lookup, transactional branch deletion, and paginated listing are implemented. Schema initialization creates history node and branch indexes. Focused local integration tests and Temporal v1.33.0's `HistoryV2PersistenceSuite` pass through a test-only history adapter. Execution-store wiring, full integration, and broader failure testing remain.
5. **Workflow execution and history tasks — In progress.** Initial history task insertion, ordered reads, and completion operations use a shard-fenced transaction for writes; focused tests cover stale owners, overlapping ownership transfer, pagination, and rollback. These operations are not wired into an execution store. Mutable state, current run updates, replication DLQ operations, upstream conformance, and ambiguous commit and failover tests remain.
6. **Matching tasks — Not started.** Implement task stores, task queue user data, and fairness. Cover ordering, pagination, and queue leases.
7. **Queues and Nexus — In progress.** Queue V2 is wired into the factory and passes Temporal's shared Queue V2 suite locally. Legacy system queues, replication dead-letter queues, and Nexus endpoints remain; complete all factory methods.
8. **Persistence conformance and workflows — In progress.** Temporal v1.33.0's shared history suite passes against MongoDB through a test-only adapter, and its Queue V2 suite passes through the factory. Run the other applicable persistence suites and end-to-end workflows, including timers, activities, signals, continue-as-new, and restart recovery.
9. **Operational validation — Not started.** Test database failover, load, migrations, and rolling compatibility. Publish documented compatibility results before describing a release as production-ready.
10. **MongoDB visibility — Not started.** Design and implement search attributes, filtering, counts, and pagination.

## Engineering principles

Preserve Temporal's conditional update and error semantics. Validate transaction isolation and fencing under failover. Store protobuf data and encoding information consistently with upstream contracts. Review MongoDB document limits and index access patterns. Keep schema upgrades versioned and test old and new binaries together where rolling upgrades are supported.

Reuse applicable upstream persistence test suites and retain license notices for copied material. Maintain CI against the pinned server version and track changes to the experimental interfaces. Treat release and database migration compatibility as explicit deliverables.
