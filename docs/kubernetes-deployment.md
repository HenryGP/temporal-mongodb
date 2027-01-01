# Kubernetes deployment guide

## Scope and status

This repository now contains a reproducible patch for Temporal's upstream Helm chart 1.10.0 (Temporal Server 1.33.0), MongoDB values examples, and a matching schema Job. Both `defaultStore` and `visibilityStore` render as this plugin's `customDatastore`; the chart uses the custom server image for every server role. The schema Job reads the MongoDB URI from an existing Secret and the upstream SQL/Cassandra/Elasticsearch schema Job is suppressed for this deployment.

For a cloud-hosted MongoDB backing database, see the separate [Kubernetes deployment with MongoDB Atlas](atlas-kubernetes-deployment.md) guide.

The chart has been prepared, linted and rendered locally. The server image builds with Podman and its non-root identity and schema command have been checked. On 2027-01-01, the chart was installed in the single-node Podman-backed kind cluster with MongoDB Atlas Free (M0) as the backing database. Helm reported the release deployed, and the frontend, history, matching, worker, and admin-tools deployments were ready. The operator reports successful functional checks. This is an evaluation result, not a production support claim. Broader failover, recovery, upgrade, security-role, and capacity validation remains. Review the [implementation plan](kubernetes-implementation-plan.md), [compatibility record](compatibility.md), and [operations limits](operations.md) before deploying.

## Compatibility and maintained patch

The supported evaluation baseline is upstream chart `temporal` 1.10.0 and Temporal Server 1.33.0. `scripts/prepare-temporal-helm-chart.sh` verifies the chart archive SHA-256 and applies the small patch in `charts/temporal-mongodb-plugin/patches/temporal-1.10.0.patch`. A chart upgrade must update the pinned digest, review/rebase the patch, and pass the chart render checks before use.

```sh
scripts/prepare-temporal-helm-chart.sh .build/temporal-chart
scripts/check-temporal-helm-render.sh .build/temporal-chart
```

Helm 3.19.4 is the version used in CI. The values example sets one replica per role and disables the optional UI. Adjust replica counts, resources, scheduling, disruption budgets, TLS and ingress for the target cluster after testing those settings there.

## Local Podman + kind setup
The Make targets cover the common lifecycle. Run `make help` for a short command list.

```sh
make kind-up
make kind-secret MONGO_ENV_FILE=/secure/path/temporal-mongodb.env
make kind-install
make kind-port-forward
# in another terminal
make synthetic-workflow SMOKE_TARGET=kind
```

`kind-up` creates or reuses the named cluster, builds and loads the custom image, and prepares/lints/renders the chart. It does **not** install Temporal. `kind-install` installs the Helm release and starts Temporal after the MongoDB Secret exists. `kind-uninstall` removes only the Helm release; `kind-down` deletes the whole kind cluster and its Kubernetes resources. `kind-port-forward` stays in the foreground, so run the smoke target from another terminal.

Each Kubernetes operation uses the `kind-$(KIND_CLUSTER_NAME)` context explicitly. Override it with `KUBE_CONTEXT=...` when using a differently named context; the current kubectl context does not control these targets.

The local test cluster is named `temporal-mongodb` and uses kind's experimental Podman provider. Keep the Podman machine running; the current local machine has 5 CPUs and 4 GiB memory. kind runs one Kubernetes node container inside that VM.

Install the tools with Homebrew:

```sh
brew install podman kind kubectl helm
```

The repository CI and chart checks use Helm 3.19.4. Verify the installed version before running the chart checks:

```sh
helm version --short
```

The Makefile defaults `HELM_BIN` to `helm`. If the verified Helm 3.19.4 executable has another name or path, set `HELM_BIN=/path/to/helm3.19.4` when invoking Make, and use that executable for direct Helm commands. The cluster setup and server image loader are repeatable:

```sh
scripts/setup-kind-cluster.sh
kubectl --context kind-temporal-mongodb config current-context
kubectl --context kind-temporal-mongodb get nodes -o wide
make server-image SERVER_IMAGE=temporal-mongodb-server:dev
scripts/kind-load-server-image.sh
```

The setup script selects `KIND_EXPERIMENTAL_PROVIDER=podman`, creates the named cluster with `kindest/node:v1.37.0` if it does not exist, selects its kubectl context, and waits for the node to become Ready. The image loader copies a Podman image directly into each kind node's containerd store without pushing it to a registry. To remove only this test cluster, run `KIND_EXPERIMENTAL_PROVIDER=podman kind delete cluster --name temporal-mongodb`; this keeps the Podman machine and its other containers intact.

Use the `helm` command below after verifying it reports Helm 3.19.4. The local cluster uses kind 0.33.0, kubectl 1.38.0, Kubernetes node image v1.37.0 and Helm 3.19.4. Record these versions with integration results.

## Build and publish the server image

Build both the server and MongoDB schema initializer in the same non-root image using Podman:

```sh
make server-image SERVER_IMAGE=temporal-mongodb-server:dev
```

For a remote Kubernetes cluster, push the image to a registry available to its nodes and set `server.image.repository` and `server.image.tag` in a private deployment values file. Pin the released image by immutable digest for repeatable deployment. The repository has not published an image or established a release digest. For a local Kubernetes cluster, load the built image using that cluster's Podman-compatible image loading workflow.

## Provision MongoDB and secrets

Use a MongoDB replica set or supported managed MongoDB service reachable from all Temporal pods. Keep the database stable and use separate index names for default persistence and visibility as shown in the values file.

For this local kind setup, the existing Podman Compose MongoDB publishes port 27017 from the Podman VM. The Compose hostname `mongodb` is not resolvable inside Kubernetes. Find the IPv4 gateway for kind's Podman bridge and use it in the URI:

```sh
KIND_IPV4_GATEWAY="$(podman network inspect kind | python3 -c 'import json,sys; print(next(s["gateway"] for s in json.load(sys.stdin)[0]["subnets"] if ":" not in s["gateway"]))')"
printf 'kind Podman gateway: %s\n' "$KIND_IPV4_GATEWAY"
```

On the current machine that address is `10.89.1.1`. A temporary Kubernetes pod successfully pinged the existing MongoDB using `mongodb://${KIND_IPV4_GATEWAY}:27017/?replicaSet=rs0&directConnection=true`. `directConnection=true` avoids following the single-node replica set's Compose-only advertised hostname. This is for the local unauthenticated test database only; use an authenticated, TLS-protected MongoDB URI for other environments. Never use `localhost` from a Temporal pod.

Create `temporal-mongodb-credentials` outside Helm with `MONGODB_URI` and `MONGODB_DATABASE`. The schema Job reads both values from this same Secret that the server uses, so its schema initialization targets the server's database. Server config rendering also reads both values at container startup, keeping them out of Helm values and the rendered ConfigMap. For this local test, create a mode-600 temporary env file and apply the Secret:

```sh
umask 077
MONGO_ENV_FILE="$(mktemp)"
printf 'MONGODB_URI=mongodb://%s:27017/?replicaSet=rs0&directConnection=true\nMONGODB_DATABASE=temporal_kind\n' "$KIND_IPV4_GATEWAY" > "$MONGO_ENV_FILE"
kubectl --context kind-temporal-mongodb create namespace temporal --dry-run=client -o yaml | kubectl --context kind-temporal-mongodb apply -f -
kubectl --context kind-temporal-mongodb -n temporal create secret generic temporal-mongodb-credentials \
  --from-env-file="$MONGO_ENV_FILE" --dry-run=client -o yaml | kubectl --context kind-temporal-mongodb apply -f -
rm -f "$MONGO_ENV_FILE"
```

Use a schema-management identity for the Job and a least-privilege runtime identity where the MongoDB permissions model permits it. Supply CA and client certificate files as Kubernetes Secrets when required. `examples/helm/values-mongodb-tls.yaml` shows how to mount the CA into server and schema containers; include `tls=true` and `tlsCAFile=/etc/temporal/mongodb-ca/ca.crt` in the MongoDB URI when using that overlay.

## Install

```sh
make server-image SERVER_IMAGE=temporal-mongodb-server:dev
scripts/prepare-temporal-helm-chart.sh .build/temporal-chart
helm --kube-context kind-temporal-mongodb upgrade --install temporal .build/temporal-chart \
  --namespace temporal \
  --values examples/helm/values-mongodb.yaml \
  --wait --timeout 10m
```

For TLS, include `--values examples/helm/values-mongodb-tls.yaml`. The example sets `TEMPORAL_BOOTSTRAP_DEFAULT_NAMESPACE=false`; the chart's namespace Job creates `default` after the frontend is available. The upstream role Deployments, Services, membership ports, TCP probes, metrics wiring and optional Web UI remain in use.

The MongoDB schema Job is a Helm pre-install/pre-upgrade hook. On first install it must succeed before the server roles start. Helm hook ordering does not stop existing server writers during an upgrade. For a schema migration, stop all Temporal writers, verify a MongoDB backup, run the schema upgrade in the approved maintenance window, and only then start the new server version. The plugin currently does not have a verified rolling schema upgrade path. If the Job fails, inspect its logs, fix MongoDB connectivity or permissions, and retry the Helm release; do not start server pods against an uninitialized schema.

## Verify using CLI

Forward the frontend service and check health with Temporal CLI:

```sh
kubectl --context kind-temporal-mongodb -n temporal port-forward svc/temporal-frontend 7233:7233
temporal operator cluster health --address localhost:7233
temporal operator namespace list --address localhost:7233
temporal workflow list --namespace default --address localhost:7233
```

To run a repeatable workflow with three visible activities, follow the [synthetic workflow smoke guide](synthetic-workload.md). For this kind cluster, keep the port-forward open and run `scripts/run-synthetic-workflow.sh kind localhost:7233`. Then inspect the printed workflow ID with Temporal CLI. You can also run one of the [Go SDK examples](samples-go.md) against `localhost:7233`. Verify workflow execution, describe/show, and visibility filters before scaling role replicas or directing real traffic.

Useful Kubernetes checks:

```sh
kubectl --context kind-temporal-mongodb -n temporal get deployments,pods,services,jobs
kubectl --context kind-temporal-mongodb -n temporal logs job/temporal-mongodb-schema
kubectl --context kind-temporal-mongodb -n temporal logs deployment/temporal-frontend
```

The exact Job name is release-prefixed by Helm. Use `kubectl --context kind-temporal-mongodb -n temporal get jobs` to see it. An optional Temporal Web UI can be enabled using the upstream chart's `web.enabled`; UI delivery and browser behavior need a separate check in the target cluster. CLI access is the verification path documented here.

## Operations to configure and validate

- **Membership and networking:** the chart config binds role RPC interfaces to `0.0.0.0` and sets `global.membership.broadcastAddress` from the pod IP. Preserve the chart Services and allow peer traffic on role RPC and membership ports. Do not expose membership ports outside the namespace.
- **Resources and availability:** size CPU and memory from measured workloads. Configure replica counts, topology spread, affinity, PodDisruptionBudgets and termination grace periods only after testing ownership transfer and recovery. The one-replica values file is for an evaluation cluster.
- **Probes:** the upstream chart defaults to TCP probes for server roles. Confirm readiness and liveness behavior through MongoDB failover and restart tests; TCP acceptance alone does not establish store readiness.
- **NetworkPolicy:** add cluster-specific ingress and egress rules for Temporal peer traffic, DNS, MongoDB and approved clients. The right MongoDB egress rule depends on whether the service is in-cluster, on-premises or managed.
- **Security:** configure Temporal frontend and internode TLS/authentication, MongoDB TLS, least-privilege credentials, Secret rotation and restrictive NetworkPolicies. The example TLS overlay only mounts MongoDB CA material; it is not a complete security profile.
- **Observability:** collect Temporal role logs and metrics, MongoDB metrics, Kubernetes readiness/restart events and Job status. Set alerts from measured behavior.
- **UI:** enable it only if needed. Validate UI version, frontend address, ingress path and browser network requests independently.
- **Backup and recovery:** test replica set failure, node/pod loss, backup restore, schema Job failure and recovery, and application workflow durability before production consideration.

The initial Atlas-backed Kubernetes install and operator-reported functional checks succeeded. The full workflow, failover, and recovery suite remains unrun. The [implementation plan](kubernetes-implementation-plan.md) records the remaining validation.
