# Helm deployment implementation plan

## Goal and starting point

Deploy the custom Temporal Server on Kubernetes with MongoDB for both core persistence and visibility, using the upstream Temporal Helm chart wherever practical. The evaluation baseline is Temporal Server v1.33.0 and upstream chart `temporal` 1.10.0. The archive SHA-256 is `e384688040856592b76f52a7d35f1ea19de1ca3e1ceb7faba734e1054872b6b7`.

The local branch now contains a reproducible chart fetch/checksum/patch script, chart patch, MongoDB evaluation and TLS values overlays, a MongoDB schema Job, render assertions, and CI chart validation. The non-root server/schema image builds locally with Podman. Helm lint and render checks pass. A single-node kind cluster is now running on Podman, and the locally built server image is loaded into containerd. The chart has not yet been deployed; Temporal roles, workflows and recovery behavior have not been integration-tested.

## Maintenance strategy

Prefer upstream extension points where available. Chart 1.10.0 does not render this plugin's `customDatastore`, so this repository maintains a small patch pinned to the chart archive digest. `scripts/prepare-temporal-helm-chart.sh` verifies the archive, extracts it and applies the versioned patch. A chart upgrade must update and review the patch, run render checks, and repeat integration tests. Do not copy the full upstream chart into this repository.

## Ordered work and current status

1. **Establish the chart baseline — complete.** The exact upstream chart/version and archive digest are pinned. The fetch-and-patch script fails on digest mismatch or patch drift. It was run against the locally cached archive, which passed the recorded checksum and patch application.

2. **Package the server — local evaluation image complete; release publication outstanding.** `Dockerfile.server` packages `temporal-server` and `temporal-mongodb` in a non-root image. Podman build succeeded; image identity and schema command were checked. CI and tagged-release workflows build and scan it. The image is not published or pinned by release digest; that requires the project's registry/release destination. Target architecture, mounted certificate behavior and signal handling still need cluster/release verification.

3. **Adapt server startup and namespace bootstrap — code complete; Kubernetes runtime verification outstanding.** The binary accepts chart config/service environment variables with explicit flag precedence. The example disables local bootstrap and enables the upstream namespace Job for `default`. Focused Go tests pass. Role lifecycle and namespace Job behavior have not run in Kubernetes.

4. **Wire MongoDB persistence and visibility — render implementation complete.** The patch recognizes `customDatastore`, skips SQL password variables and empty SQL password Secrets, and leaves MongoDB configuration in the Temporal config template. The sample values render `defaultStore` and `visibilityStore` with distinct index names, MongoDB URI/database environment lookups, and an existing Secret reference. The rendered output contains no URI value or built-in database setup. Runtime connection, auth and TLS remain to verify.

5. **Gate startup on schema initialization — Job implementation/render complete; runtime failure and upgrade tests outstanding.** The patched chart adds a pre-install/pre-upgrade schema Job using `/usr/local/bin/temporal-mongodb schema-init`, the matching server image and a Secret key reference. The built-in SQL/Cassandra/Elasticsearch schema Job is suppressed. Job retry/deadline settings are configurable. Helm hooks do not stop existing writers during upgrades; the operator guide requires controlled shutdown and backup before schema migrations. Job success/failure and recovery have not been exercised in Kubernetes.

6. **Configure Kubernetes operations — chart-backed evaluation configuration complete; runtime validation outstanding.** The values retain upstream services, pod-IP broadcast address, role ports, TCP probes, metrics and scheduling hooks. The example sets a single replica per role; a MongoDB CA mount overlay covers server and schema containers. Cluster-specific NetworkPolicies, resources, disruption settings, security/authentication, UI and failover behavior still need target-cluster validation.

7. **Add chart validation to CI — complete.** CI pins Helm 3.19.4, prepares the digest-pinned chart, lints it, checks expected MongoDB stores/schema Job/Secret references and rejects built-in database tools and rendered credentials. A second render covers MongoDB CA mounts and optional UI. The same scripts pass locally.

8. **Run an isolated Kubernetes integration — cluster setup complete; application validation remains.** Podman + kind 0.33.0, kubectl 1.38.0, Helm 3.19.4 and a single-node Kubernetes v1.37.0 cluster are installed and healthy. The local custom server image is loaded into containerd. No Temporal release has been installed and no application pod has been started. A reusable three-activity SDK smoke workload is available at `scripts/run-synthetic-workflow.sh`; its CLI builds and its help output is verified, but it has not yet been run against a server. Next, provision MongoDB connectivity for the cluster, deploy the prepared chart, run the smoke plus visibility/restart and schema failure/recovery checks, and record all component versions.

## Operator guide and production boundary

The operator path is documented in [kubernetes-deployment.md](kubernetes-deployment.md), with examples under `examples/helm/`. It includes image preparation, Secret provisioning, chart preparation, install, CLI verification, schema sequencing and operations caveats. The production validation items in step 9 remain separate: authenticated MongoDB/TLS, failure and load testing, point-in-time backup/restore, RPO/RTO, credential rotation, upgrade/rollback, production-shaped performance and compatibility matrix. No production support claim should be made until those pass.
