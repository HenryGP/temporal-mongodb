# Temporal Server integration design

## Status and scope

This document records the integration design for Temporal Server **v1.33.0**. The `mongodb` package exposes a factory implementing Temporal's factory interfaces and creates a MongoDB driver client per factory. Initial shard, namespace, cluster metadata, classic and fair matching, legacy queues, Queue V2, and Nexus endpoint stores are implemented; other store constructors return errors. The executable currently initializes the schema marker. Compatibility is a target until the persistence suites and end-to-end workflows pass. Temporal labels its custom datastore server option experimental; review the interfaces whenever the pinned server version changes.

The plugin is a separate Go module. A custom Temporal Server binary must compile it in and pass its factory to the server. Installing this module or editing YAML alone cannot add MongoDB to the standard Temporal Server binary. Initial visibility will use Temporal's PostgreSQL visibility store; MongoDB visibility is a separate future milestone.

## Integration path

```text
Custom server entry point
  -> temporal.NewServer(temporal.WithCustomDataStoreFactory(factory), ...)
  -> persistence.defaultStore selects customDatastore configuration
  -> AbstractDataStoreFactory.NewFactory(custom config, dependencies)
  -> persistence.DataStoreFactory
  -> Temporal managers and MongoDB-backed stores
```

The entry point will load a full Temporal configuration, select services, construct the plugin factory, and pass it through `temporal.WithCustomDataStoreFactory`. It must handle startup errors and graceful shutdown. Temporal offers `WithServerConfigFilePath`, `WithConfigLoader`, and `WithConfig` for supplying configuration. PostgreSQL visibility also requires the PostgreSQL SQL plugin to be linked into the custom binary, as in Temporal's server entry point.

Temporal's `DataStoreFactoryProvider` selects the backend using the datastore named by `persistence.defaultStore`. For a custom datastore it calls the injected factory with the custom configuration, resolver, cluster name, logger, metrics handler, and serializer. Temporal builds its managers around the resulting stores and applies its own wrappers. The provider can be invoked during cluster metadata initialization, system namespace initialization, and service initialization, so factory construction and resource ownership must support multiple instances. Temporal calls the datastore factory's `Close` through lifecycle hooks; initialization paths also need to release their resources. Store closures and factory closure must not prematurely close resources shared by another instance.

## Factory contracts

The plugin implements `client.AbstractDataStoreFactory`. Its `NewFactory` returns `persistence.DataStoreFactory` directly, **without an error return**. This affects validation and connection design: parse and validate configuration before server startup where possible; preserve initialization failures so a store constructor can return an actionable error. Avoid panics or silently returning unusable stores. Decide connection ownership and shutdown behavior explicitly during implementation.

The v1.33.0 `persistence.DataStoreFactory` requires these methods:

| Method | Responsibility |
| --- | --- |
| `NewShardStore` | Shard state and ownership checks. |
| `NewMetadataStore` | Namespace metadata. |
| `NewClusterMetadataStore` | Cluster metadata. |
| `NewExecutionStore` | Workflow executions, mutable state, history, and history tasks. |
| `NewTaskStore`, `NewFairTaskStore` | Matching task queues, including the fairness variant. |
| `NewQueue`, `NewQueueV2` | Queue interfaces used by Temporal. |
| `NewNexusEndpointStore` | Nexus endpoint persistence. |
| `Close` | Release resources owned by the factory. |

Each returned store has its own interface in `common/persistence/persistence_interface.go`. Implementing the factory signatures alone does not satisfy those contracts. In particular, conditional writes, shard ownership fencing, transaction boundaries, ordering, pagination, retries, and Temporal error types must match upstream behavior. Add compile-time interface assertions when the concrete types exist, and use upstream persistence suites to check behavior.

## Configuration design

This fragment shows the intended shape only. It is not a runnable configuration: connection management, credentials, the server entry point, and schema setup remain to be implemented. Add it to a complete Temporal configuration based on the pinned release's examples when the plugin supports it.

```yaml
persistence:
  defaultStore: mongodb-default
  visibilityStore: postgres-visibility
  numHistoryShards: 4
  datastores:
    mongodb-default:
      customDatastore:
        name: mongodb
        indexName: temporal
        options:
          uri: "mongodb://localhost:27017/?replicaSet=rs0&directConnection=true"
          database: "temporal"
    postgres-visibility:
      sql:
        pluginName: postgres12
        databaseName: temporal_visibility
        connectAddr: 127.0.0.1:5432
        connectProtocol: tcp
        user: temporal
        password: temporal
```

`defaultStore` and `visibilityStore` name entries in `datastores`. Temporal requires a visibility store and validates that each datastore specifies one backend. `customDatastore` exposes `name`, `indexName`, and an untyped `options` map; the plugin must define and validate its own option schema. `indexName` is Temporal's identifier for the custom datastore and should be unique across configured custom and visibility stores. Its mapping to a MongoDB database remains a design decision. The sample credentials are placeholders for local development; configuration and secret handling need their own design. The number of history shards is a cluster initialization choice and must be planned before first startup.

The factory requires `name: mongodb`, a nonempty `indexName`, a MongoDB connection string in `options.uri`, and a database name in `options.database`. The database name is separate from Temporal's `indexName`. The driver validates connection options during client creation. Client creation does not establish that the database is reachable or that authentication and permissions work; operations report those errors. Configuration errors are reported by store constructors because Temporal's `NewFactory` cannot return an error. The remaining unimplemented stores fail at construction. Each factory owns its client and closes it on shutdown. The URI is not included in this package's errors.

## Shard store

The `shards` collection uses the Temporal shard ID as `_id`, with `range_id`, serialized `data`, and its `encoding`. MongoDB's default unique `_id` index provides shard identity. Create handles concurrent insert races by reading the winning document. Updates match both the shard ID and previous range ID in a single conditional write; a mismatch is reported as Temporal's `ShardOwnershipLostError`. Reads use the primary with majority read concern and writes use majority write concern.

This implements shard operations only. A successful ownership check is a point-in-time observation and cannot protect a subsequent independent write. Workflow and history-task operations must enforce the shard fence inside their own atomic write or transaction. Ambiguous writes, failover, the upstream persistence suite, and full server integration remain to be tested before compatibility is claimed.

## Cluster metadata records

Cluster records use `cluster_metadata`, keyed by cluster name in `_id`. A new record starts at version 1; updates match the existing version and advance it atomically. Conflicting creates and stale updates return errors. Membership records use `cluster_members`, keyed by host ID, and include role, address, heartbeat, session start, and expiry. The store supports listing, filtering, pagination, and pruning expired members. Both collections use primary reads and majority read and write concerns; the factory creates the store. Further upstream conformance, failover, and load tests remain outstanding.

## Namespace records

Initial namespace operations use `namespaces` documents keyed by the 16-byte namespace UUID in `_id`. Documents hold the name, serialized data, encoding, global flag, and notification version. Listing orders UUIDs and returns the last ID as its page token. Schema initialization creates a unique name index and a global notification counter initialized to 1. Creation increments the counter and inserts the namespace in one majority-committed transaction. Updates and renames match the supplied global notification version and atomically increment it while replacing the namespace record. Failure rolls both changes back. Deletion by ID or name is idempotent and does not advance the global counter, matching the upstream SQL store. The factory checks the schema marker, counter, unique index, and transaction-capable topology before returning the store. Run schema initialization first. Upstream conformance and failover testing remain.

## History records

Initial history write operations use `history_nodes` for event batches and `history_branches` for serialized branch metadata. Node identity contains the shard, tree, branch, node, and transaction IDs; branch identity contains the shard, tree, and branch IDs. Repeated writes to the same identity replace the record, following the upstream PostgreSQL backend. The first node and its new branch metadata are written in one majority-committed transaction. Deletion targets one node transaction and rejects attempts to delete ancestor nodes.

History reads select a branch and node range, order node IDs ascending with transaction IDs descending, and reverse both directions for reverse reads. Pagination resumes after the last node and transaction; metadata-only reads omit event data. Schema initialization creates a compound index for these access patterns.

Forking a history branch writes the supplied serialized tree information under the new branch identity. Tree lookup returns all branch information for the selected shard and tree; schema initialization creates a compound index for these lookups.

Branch deletion atomically removes the branch record and the node ranges supplied by Temporal's history manager. The manager determines which ancestor ranges are safe to delete. Listing branches uses a page token containing the last shard, tree, and branch IDs.

These operations are not yet wired into the execution store. Temporal v1.33.0's `HistoryV2PersistenceSuite` passes through a test-only adapter that exposes the history methods to Temporal's execution manager. That does not validate the full execution store or a running server. The eventual factory must configure suitable read and write concerns. Broader failure and failover tests remain necessary before using them as Temporal persistence.

## History tasks

Initial history task operations store immediate and scheduled task blobs in `history_tasks`, keyed by shard, category, fire time in nanoseconds, and task ID. A compound index supports ordered range reads. Insertions update a shard fence and insert tasks in one majority-committed transaction: the write to the shard document makes a concurrent ownership change conflict with the transaction. This serializes guarded writes for the same shard and needs load and failover testing. Reads and completion support immediate and scheduled categories. The operations are not yet wired into the execution store, and workflow updates must include their task writes and shard fence in the same transaction.

## Queue V2

Queue metadata and messages use `queues_v2` and `queue_v2_messages`. Enqueue increments the queue's last message ID and inserts the message in one majority-committed transaction. Range deletion updates the minimum visible ID and deletes the eligible messages transactionally; the last message is retained as in Temporal's SQL backend. Schema initialization creates ordering indexes, and the factory checks schema readiness before creating the store. Temporal v1.33.0's shared Queue V2 suite passes locally through the factory. The execution store’s replication DLQ remains separate work.

The example URI is for a server process running on the host with the project's single-node Podman replica set. The replica set advertises the container hostname `mongodb`, which the host may not resolve. `directConnection=true` directs the driver to the published host port; a deployed replica set should instead advertise addresses reachable by its clients and use an appropriate discovery URI.

Temporal has a separate `VisibilityStoreFactory` and `WithCustomVisibilityStoreFactory` for a custom visibility backend. MongoDB visibility requires that interface plus query, search attribute, and pagination semantics; the core persistence factory does not provide it. PostgreSQL visibility requires its own database and versioned Temporal visibility schema.

## Delivery sequence

1. Define and validate the MongoDB configuration and lifecycle, including error propagation from the no-error `NewFactory` seam.
2. Add the custom server entry point and configuration loading, wiring the factory and PostgreSQL visibility. Keep startup explicitly unavailable until the required stores exist.
3. Implement each store in the order in the [implementation plan](../IMPLEMENTATION_PLAN.md), with interface assertions and focused behavior checks.
4. Run Temporal's applicable persistence suites, then exercise complete workflows, restarts, concurrency, failures, and database failover before claiming compatibility.
5. Record tested Temporal and MongoDB versions and repeat the interface and behavior review on every Temporal upgrade.

## Upstream references

- [Server options and factory injection](https://github.com/temporalio/temporal/blob/v1.33.0/temporal/server_option.go)
- [Abstract datastore factory](https://github.com/temporalio/temporal/blob/v1.33.0/common/persistence/client/abstract_data_store_factory.go)
- [Factory selection and lifecycle](https://github.com/temporalio/temporal/blob/v1.33.0/common/persistence/client/fx.go)
- [Store interfaces](https://github.com/temporalio/temporal/blob/v1.33.0/common/persistence/persistence_interface.go)
- [Visibility factory](https://github.com/temporalio/temporal/blob/v1.33.0/common/persistence/visibility/factory.go)
- [PostgreSQL development configuration](https://github.com/temporalio/temporal/blob/v1.33.0/config/development-postgres12.yaml)

## Nexus endpoints

The `nexus_endpoints` collection stores the serialized endpoint payload and its optimistic version. The `nexus_metadata` document records the table version. Each create, update, or delete advances that version in the same MongoDB transaction as the endpoint change; stale table and endpoint versions are rejected. Lists read the table version and endpoint page from the same transaction snapshot. Temporal v1.33.0’s shared Nexus endpoint suite and a concurrent table-version conflict test pass against the factory. The factory requires initialized schema and a transaction-capable MongoDB deployment.

### History appends during workflow creation

As in Temporal v1.33's SQL implementation, creation appends initial history before the shard-fenced transaction that writes the workflow execution and tasks. A failed history append prevents that transaction from starting. If the later transaction fails, the appended history remains; retrying the same node is idempotent. Local integration tests cover successful creation, validation and MongoDB storage failures during append, rollback after an append, and retry. This does not establish full execution-store conformance or automatic cleanup of orphaned history.

The creation tests also exercise duplicate runs, a shard transfer before the guarded write, and a commit response labeled `UnknownTransactionCommitResult`. The last case runs only when `MONGODB_FAILPOINT_TEST_URI` points to a dedicated disposable MongoDB instance started with test commands enabled. The injected response verifies the driver's commit retry and checks that one execution, current record, and task remain. It does not simulate every possible network failure or failover.

The partial execution store is also exercised through a test-only adapter using selected Temporal v1.33 creation tests. Those cases do not establish conformance for update, conflict resolution, or the complete execution store. Snapshot tests cover all currently represented component types and confirm rollback when an individual component exceeds MongoDB’s BSON document limit.

The upstream `TestCreate_Conflict` case passes through the test-only adapter, including Temporal’s expected `WorkflowConditionFailedError`. The full suite also requires execution operations that have not been implemented.

Workflow execution deletion removes its execution and component records in one transaction. Current-execution deletion filters by run ID and archetype so a request for an older run does not delete the current one. Four Temporal v1.33 upstream deletion cases pass through the test-only adapter; the execution store remains unavailable through the factory.

## Matching task stores

The classic and fair matching stores use separate queue metadata and task collections. Classic tasks are ordered by task ID within a subqueue; fair tasks are ordered by pass and task ID. Task insertion obtains a conditional write on the queue range in the same transaction, so an ownership change conflicts with a stale writer. Fair task completion can also check the queue range. Versioned queue user data is shared between the two stores; each transaction updates user-data records and their build ID membership together.

Schema initialization creates the matching collections and ordering and build ID indexes. Both factory constructors verify the required schema and transaction-capable topology. Temporal v1.33.0’s shared task queue metadata, classic task, fair task, and user-data suites pass locally through the factory. Operational failover, load testing and a full Temporal Server workflow remain separate milestones.

## Legacy system queues

The factory exposes Temporal’s legacy queue interface using `legacy_queue_metadata` and `legacy_queue_messages`. Positive queue types hold normal messages and their negative counterparts hold dead-letter messages. Enqueue advances a persisted high-water mark and inserts the message in the same majority-committed transaction. Message IDs remain monotonic even if all messages are deleted. Normal and dead-letter acknowledgment metadata use independent version checks. Reads and range deletion use the lower-exclusive, upper-inclusive boundaries used by Temporal’s SQL queue implementation.

Schema initialization creates the metadata and message indexes, and the factory checks them before constructing a queue. Temporal v1.33.0’s shared legacy queue suite passes through the factory. Focused tests cover concurrent acknowledgment updates, rollback, message boundaries, paging, missing indexes, and an injected unknown commit result on a disposable MongoDB instance. Full database failover and load validation remain operational work.
