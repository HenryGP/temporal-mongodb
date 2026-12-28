# Development compatibility record

These are observed test results, not a supported-version promise or production-readiness claim. The custom persistence interface remains experimental.

| Temporal Server module | Go | MongoDB | Visibility | Observed coverage |
| --- | --- | --- | --- | --- |
| v1.33.0 | 1.27.5 | 8.0.40, single-node Podman replica set | PostgreSQL 16.16, Temporal PostgreSQL v12 visibility schema v1.15 (historical run) | Factory-backed persistence suites; isolated workflow, visibility and server-restart smoke tests; global namespace and workflow-history replication, namespace failover, workflow completion replicated back between two isolated server clusters, and admin read/purge of synthetically inserted namespace and history DLQ tasks. This row predates MongoDB visibility and is retained as historical evidence. |
| v1.33.0 | 1.27.5 | 8.0.40, single-node Podman replica set | MongoDB 8.0.40, same replica set and database as core persistence | Visibility writes/reads; keyword, keyword-list, text, datetime, numeric, boolean, custom and mapped search-attribute queries; null and system-field filters; counts/grouping; admin and CHASM list/count; keyset pagination during concurrent insert; concurrent version-conditional upserts (five repeated runs). Also isolated workflow completion/failure and restart recovery; two-cluster namespace failover, bidirectional workflow history replication, synthetic DLQ administration and generated DLQ merge/recovery. |
| v1.33.0 | 1.27.5 | 8.0.40, three-node disposable Podman replica set | MongoDB visibility | Primary stepdown during 12 workers × 50 conditional visibility upserts; final versions verified after election. Injected visibility write-concern error followed by idempotent replay and single-record check; injected execution transaction `UnknownTransactionCommitResult` while visibility load was active, then stepped down primary with commit retry in flight; verified commit retry, workflow mutation and shard fencing. |

These runs were performed locally on 2026-12-28 on an Apple M4 host. The Podman machine now has 4 GiB assigned. A previous three-node failover repeat exhausted the earlier 2 GiB machine and stopped the development MongoDB container; the machine and replica set were recovered, and the full local integration suite passed afterward. The failover script checks available Podman memory before launching nodes.

Isolated test-only fault-injection runs verified namespace DLQ insertion and merge recovery, history DLQ V2 insertion and merge recovery with transition history enabled, and legacy history DLQ insertion and merge recovery with transition history disabled.

The recorded workflow and replication cases are small and isolated. Visibility query semantics now have broad focused coverage, but representative query plans, index growth and throughput, concurrent production workloads, additional DLQ failure and merge scenarios, interrupted and ambiguous commits under failover, database recovery under load, rolling upgrades, authorization and deployment topologies remain unverified. These results do not establish production readiness.

See [local development](local-development.md) for reproducible test commands and [the implementation plan](../IMPLEMENTATION_PLAN.md) for remaining work.

In an isolated fault-injection run, forcing Temporal v1.33's legacy history DLQ while transition history was enabled produced a `SyncVersionedTransitionTask` that the server's legacy DLQ read handler rejected with an internal panic. This is a server-side legacy DLQ limitation observed in the pinned version, not a result for the default history DLQ V2, whose isolated failure-and-merge test passed. Do not select the legacy/transition-history combination on the basis of these tests.
