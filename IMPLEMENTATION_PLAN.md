# Implementation plan

The goal is an independent Go module implementing Temporal Server's custom persistence interfaces using MongoDB. This repository currently contains project scaffolding only. The `cmd/temporal-mongodb` executable prints a placeholder and does not start Temporal or connect to MongoDB. The planned integration is a custom Temporal Server binary that injects the datastore factory. Initial development will use PostgreSQL for visibility while MongoDB visibility is evaluated separately. Temporal's custom factory is experimental, so compatibility must be established for each supported Temporal release. The initial compatibility anchor is Temporal Server v1.33.0, which requires Go 1.27.5.

## Milestones

1. Establish the module, pinned Temporal version, build, CI, and compatibility matrix. Provide a custom server entry point and configuration.
2. Implement MongoDB connection management, configuration validation, index creation, and versioned schema migrations. Use a replica set for development and transaction testing.
3. Implement shard, namespace, and cluster metadata stores, including conditional updates and ownership fencing.
4. Implement history branches and ordered event storage. Verify retries and partial failures against existing backend behavior.
5. Implement workflow execution, mutable state, current run updates, and durable history tasks. Specify transaction boundaries and test stale owners, concurrent writes, and ambiguous commits.
6. Implement matching task stores, task queue user data, and fairness. Cover ordering, pagination, and queue leases.
7. Implement system queues, dead-letter queues, and Nexus endpoints. Wire all factory methods.
8. Run shared Temporal persistence suites and end-to-end workflows, including timers, activities, signals, continue-as-new, and restart recovery.
9. Test database failover, load, migrations, and rolling compatibility. Publish documented compatibility results before describing a release as production-ready.
10. Design and implement MongoDB visibility, including search attributes, filtering, counts, and pagination.

## Engineering principles

Preserve Temporal's conditional update and error semantics. Validate transaction isolation and fencing under failover. Store protobuf data and encoding information consistently with upstream contracts. Review MongoDB document limits and index access patterns. Keep schema upgrades versioned and test old and new binaries together where rolling upgrades are supported.

Reuse applicable upstream persistence test suites and retain license notices for copied material. Maintain CI against the pinned server version and track changes to the experimental interfaces. Treat release and database migration compatibility as explicit deliverables.
