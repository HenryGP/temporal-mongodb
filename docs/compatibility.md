# Development compatibility record

These are observed test results, not a supported-version promise or production-readiness claim. The custom persistence interface remains experimental.

| Temporal Server module | Go | MongoDB | Visibility | Observed coverage |
| --- | --- | --- | --- | --- |
| v1.33.0 | 1.27.5 | 8.0.40, single-node Podman replica set | PostgreSQL 16.16, Temporal PostgreSQL v12 visibility schema v1.15 | Factory-backed persistence suites; isolated workflow, visibility and server-restart smoke tests; global namespace and workflow-history replication, namespace failover, workflow completion replicated back between two isolated server clusters, and admin read/purge of synthetically inserted namespace and history DLQ tasks. |
| v1.33.0 | 1.27.5 | 8.0.40, three-node disposable Podman replica set | Not used | One primary stepdown followed by a workflow mutation and shard fencing check. |

These runs were performed locally on 2026-12-28 on an Apple M4 host. The three-node test caused the 2 GiB Podman machine to stop the existing development MongoDB container during a later repeat. The container was restarted, became primary and healthy, and the complete local integration suite passed afterward. The failover script now checks for additional Podman memory before launching nodes.

The recorded workflow and replication cases are small and isolated. Concurrent production workloads, failure-generated DLQ tasks and merge paths, interrupted and ambiguous commits under failover, database recovery under load, rolling upgrades, authorization and deployment topologies remain unverified. MongoDB visibility is not implemented; the tested server uses PostgreSQL visibility.

See [local development](local-development.md) for reproducible test commands and [the implementation plan](../IMPLEMENTATION_PLAN.md) for remaining work.
