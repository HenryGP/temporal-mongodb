# Development compatibility record

These are observed test results, not a supported-version promise or production-readiness claim. The custom persistence interface remains experimental.

| Temporal Server module | Go | MongoDB | Visibility | Observed coverage |
| --- | --- | --- | --- | --- |
| v1.33.0 | 1.27.5 | 8.0.40, single-node Podman replica set | PostgreSQL 16.16, Temporal PostgreSQL v12 visibility schema v1.15 | Factory-backed persistence suites; isolated workflow, visibility and server-restart smoke tests; global namespace and workflow-history replication, namespace failover, workflow completion replicated back between two isolated server clusters, and admin read/purge of synthetically inserted namespace and history DLQ tasks. |
| v1.33.0 | 1.27.5 | 8.0.40, three-node disposable Podman replica set | Not used | One primary stepdown followed by a workflow mutation and shard fencing check. |

These runs were performed locally on 2026-12-28 on an Apple M4 host. The three-node test caused the 2 GiB Podman machine to stop the existing development MongoDB container during a later repeat. The container was restarted, became primary and healthy, and the complete local integration suite passed afterward. The failover script now checks for additional Podman memory before launching nodes.

Isolated test-only fault-injection runs verified namespace DLQ insertion and merge recovery, history DLQ V2 insertion and merge recovery with transition history enabled, and legacy history DLQ insertion and merge recovery with transition history disabled.

The recorded workflow and replication cases are small and isolated. Concurrent production workloads, additional DLQ failure and merge scenarios, interrupted and ambiguous commits under failover, database recovery under load, rolling upgrades, authorization and deployment topologies remain unverified. MongoDB visibility is not implemented; the tested server uses PostgreSQL visibility. PostgreSQL is temporary test infrastructure: a MongoDB-only deployment, including visibility, is an explicit implementation goal and remains incomplete.

See [local development](local-development.md) for reproducible test commands and [the implementation plan](../IMPLEMENTATION_PLAN.md) for remaining work.

In an isolated fault-injection run, forcing Temporal v1.33's legacy history DLQ while transition history was enabled produced a `SyncVersionedTransitionTask` that the server's legacy DLQ read handler rejected with an internal panic. This is a server-side legacy DLQ limitation observed in the pinned version, not a result for the default history DLQ V2, whose isolated failure-and-merge test passed. Do not select the legacy/transition-history combination on the basis of these tests.
