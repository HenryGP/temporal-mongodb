# Kubernetes deployment path

## Status

This guide describes a deployment path and the work needed to make it usable. **This repository does not yet provide a Kubernetes-ready server image or chart, and no Kubernetes deployment has been tested.** The current compatibility and operational limits are in the [operations guide](operations.md) and [compatibility record](compatibility.md).

The Temporal custom datastore interface is experimental. Do not treat this design as a production support claim. Start with a disposable MongoDB replica set and a non-production Kubernetes namespace.

## What must be packaged

The checked-in `Dockerfile` builds `cmd/temporal-mongodb`, which provides `schema-init`; it does not build `cmd/temporal-server`. `Dockerfile.server` now builds both binaries into a non-root distroless image, and `make server-image` builds it locally with Podman. That image recipe has not yet been built and exercised in Kubernetes, published to a registry, or pinned by digest in a deployment release.

The upstream [Temporal Helm chart](https://github.com/temporalio/helm-charts) already models separate Frontend, History, Matching and Worker deployments, services, probes, resource settings, and an optional Web UI. Its current config template uses a persistence helper that recognizes SQL, Cassandra and Elasticsearch datastore entries. It does not render this plugin's `customDatastore` block. The chart also starts the official server through environment variables such as `TEMPORAL_SERVICES` and `TEMPORAL_SERVER_CONFIG_FILE_PATH`; this repository's current server binary accepts `-services` and `-config-file` flags instead. The chart cannot be used unchanged. The relevant [deployment template](https://github.com/temporalio/helm-charts/blob/main/charts/temporal/templates/server-deployment.yaml) and [persistence config helper](https://github.com/temporalio/helm-charts/blob/main/charts/temporal/templates/_helpers.tpl) were checked on 2026-12-29.

Two packaging options are reasonable:

1. Maintain a small chart for this custom server. Give each Temporal role a Deployment and use the same immutable server image with role-specific arguments.
2. Maintain a small, reviewed patch or extension to the upstream chart that preserves its Kubernetes resources while rendering MongoDB custom datastore configuration and invoking this binary correctly.

An upstream chart change or an extension point for arbitrary persistence YAML would reduce the amount of chart code this project owns. Until then, a custom chart is easier to reason about than overriding generated ConfigMaps after rendering.

## Target topology

For a production-shaped deployment, provision MongoDB separately as a supported replica set or managed MongoDB service. Run Temporal's server roles as separate workloads so they can be sized and scaled independently. Keep the UI optional and expose only the Frontend and, if desired, the UI through controlled client-facing Services or an ingress. Keep membership and inter-service ports private to the Temporal namespace.

```mermaid
flowchart LR
  Clients[SDK clients and temporal CLI] --> FE[Frontend Service]
  UI[Optional Temporal Web UI] --> FE
  FE --> H[History Deployments]
  FE --> M[Matching Deployments]
  H --> M
  H --> W[Temporal Worker Service]
  FE --> DB[(MongoDB replica set)]
  H --> DB
  M --> DB
  W --> DB
```

Each role would use the custom binary's `--services` selection (`frontend`, `history`, `matching`, or `worker`) and a common Temporal config. The custom binary defaults to all server services when `--services` is omitted, which is useful for the local one-process development server but is not the role-separated topology described here.

## Configuration and startup sequence

1. **Provision MongoDB first.** Use a transaction-capable replica set or supported managed topology, with private network access from every Temporal pod. Configure a replica-set URI with addresses resolvable and reachable from the pods. Do not use the local `directConnection=true` URI.
2. **Create secrets outside the chart release.** Put `MONGODB_URI` in a Kubernetes Secret or an external secret manager. Put CA/client certificate files in read-only Secret volumes when required. Never embed credentials in a ConfigMap, image, or checked-in values file. The MongoDB URI and database name are supplied to both schema and server workloads.
3. **Mount a production config.** Start from the MongoDB custom store configuration in `config/development-mongodb.yaml`, replacing local-only bindings and values. Configure both `defaultStore` and `visibilityStore` to use the plugin. Keep the history shard count fixed after the first start. The configuration template must set `global.membership.broadcastAddress` from the pod IP and bind role RPC and membership listeners to pod-reachable interfaces. The Kubernetes Services, cluster metadata addresses, and network policy must agree on those ports.
4. **Run schema initialization as a gated Job.** Run `temporal-mongodb schema-init -database "$MONGODB_DATABASE"` from the server image before starting any Temporal writers. Use an identity with schema-management permissions. The runtime server identity can be narrower, but must support store CRUD, transactions, and the collection/index checks performed during store construction.
5. **Start the server roles only after the Job succeeds.** Mount the same reviewed config into each role Deployment and use the appropriate `--services` argument. Start with one replica per role in a test cluster. Add replicas only after membership, ownership fencing, failover, and disruption behavior have been verified.
6. **Create the Namespace and verify the service.** The custom server bootstraps `default` when no user Namespace exists. For other Namespaces, create them with the Temporal CLI. Verify cluster health and use CLI workflow list, describe, show, and visibility filters against the Frontend Service before sending application traffic.

The [development config](../config/development-mongodb.yaml) binds to loopback for local testing and sets local cluster addresses; do not mount it unchanged. To build the local server image recipe with Podman, run `make server-image`; pass `SERVER_IMAGE=registry.example/temporal-mongodb:<tag>` to build with a registry-qualified tag before pushing it through your normal image-publishing process.

## Kubernetes-specific settings to validate

- **Membership:** each pod must advertise an address that peer pods can reach. Include the membership ports and role RPC paths in NetworkPolicy. Do not expose membership ports publicly.
- **Probes:** the upstream chart defaults to TCP probes for server roles. That can establish that a port accepts connections, but it does not verify MongoDB readiness or full Temporal health. Choose and test readiness/liveness behavior against startup, failover, and recovery before using it to gate traffic or restart pods.
- **Disruption and upgrades:** configure PodDisruptionBudgets and rollout strategy only after establishing safe replica counts and ownership transfer behavior. Schema version 1 requires stopping version-0 writers; this plugin has no verified rolling upgrade path. The first deployment should use a controlled stop, backup, schema Job, and restart procedure.
- **Sizing:** set CPU and memory requests/limits from representative workflow, history, and visibility workloads. Current local measurements use small synthetic fixtures and are not Kubernetes sizing guidance.
- **Security:** apply frontend client authentication/TLS, internode TLS where required, least-privilege MongoDB credentials, restrictive NetworkPolicies, non-root containers, read-only filesystem where supported, and externalized secrets. These settings must be validated together with the custom datastore configuration; they have not been tested end to end here.
- **Observability:** collect Temporal service logs and metrics, MongoDB driver and server metrics, and Kubernetes restart/readiness events. Define alerts and recovery objectives from measured behavior rather than adopting unverified thresholds.
- **Web UI:** if deployed, configure `TEMPORAL_ADDRESS` to the in-cluster Frontend Service. Use the root path unless a real ingress serves the UI under a subpath; only then set `TEMPORAL_UI_PUBLIC_PATH` to the matching external path and test that bundle requests return JavaScript.

## Validation before calling this deployable

The next implementation work is to build and scan the server image, add Helm templates or a maintained chart extension, render and lint the manifests, and test the schema Job plus all role Deployments on a Kubernetes cluster. Then verify MongoDB authentication and TLS, pod restarts and node disruption under load, membership recovery, backups and restore, and a schema/server upgrade. Record the Kubernetes, chart, Temporal, Go, MongoDB and driver versions in the [compatibility record](compatibility.md). Until these checks pass, the Kubernetes path is a design guide for evaluation, not a supported deployment recipe.
