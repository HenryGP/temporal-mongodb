# Kubernetes deployment with MongoDB Atlas

This guide covers an evaluation deployment of the custom Temporal Server on Kubernetes with MongoDB Atlas as the backing database for both core persistence and visibility. It follows the repository's patched Temporal Helm chart 1.10.0 and Temporal Server 1.33.0 path. Read the [Kubernetes deployment guide](kubernetes-deployment.md) and [operations limits](operations.md) for the full deployment context.

## Validation status

On 2027-01-01, this path was installed in the single-node Podman-backed kind cluster and connected to the operator's Atlas Free (M0) cluster. Helm reported release `temporal` deployed with chart 1.10.0 and Temporal Server 1.33.0. The frontend, history, matching, worker, and admin-tools deployments were all ready. The operator reports that functional checks completed successfully. The exact workflow scenarios and Atlas server patch version were not captured in this record.

This confirms an initial Atlas-backed Kubernetes evaluation path. It does not establish a supported production topology. Sustained-load recovery, repeated elections, ownership transfer, rolling upgrades, managed-service variations, and production capacity remain unverified. The plugin's compatibility and operational limits are recorded in the [compatibility record](compatibility.md).

## Atlas tier and network requirements

An Atlas Free cluster (formerly M0) can be useful for a small evaluation. It has fixed capacity and service limits, uses MongoDB 8.0, and does not support VPC peering. Check MongoDB's current [Free cluster limitations](https://www.mongodb.com/docs/atlas/reference/free-shared-limitations/) before starting. This tier is not evidence of production capacity or high availability for the Temporal workload.

Atlas requires a database user and allows connections only from addresses on the project's IP access list. Add the public egress address used by the Kubernetes nodes or their NAT gateway. For the local Podman-backed kind cluster, this is the host network's public egress address, not a kind pod or service address. Do not allow `0.0.0.0/0`. See Atlas guidance for [network access](https://www.mongodb.com/docs/atlas/security/add-ip-address-to-list/) and [driver connection strings](https://www.mongodb.com/docs/atlas/driver-connection/).

Atlas connections use TLS. Use the complete SRV connection string supplied by Atlas, beginning with `mongodb+srv://`. Leave TLS enabled. Atlas's public certificate chain does not need the custom CA overlay in `examples/helm/values-mongodb-tls.yaml`. That overlay is for deployments that require a separately mounted CA certificate.

## Prepare the Atlas project

1. Create an Atlas Free cluster in a region suitable for the Kubernetes cluster. Wait until it is available.
2. Create a dedicated MongoDB database user for this evaluation. Use a generated password and grant the access needed by Temporal. For initial setup, `readWrite` on the dedicated database is the straightforward evaluation role. The schema Job creates indexes and schema metadata, so verify whether the selected role can perform those operations. A separate schema identity and narrower runtime role can be evaluated after the first connection works.
3. Add the Kubernetes egress IP address to the Atlas project's Network Access IP access list.
4. In Atlas, open **Connect**, choose the driver connection string, and copy the full SRV URI. Replace the username and password placeholders with the database user's credentials. Percent-encode reserved characters in both values before placing them in the URI. Keep the URI out of shell arguments, checked-in files, logs, and support messages.
5. Choose a database name such as `temporal_atlas`. Temporal uses the same database for core persistence and visibility, with separate collection/index names.

## Prepare Kubernetes credentials

The Helm values and schema Job expect one Secret named `temporal-mongodb-credentials` with exactly these keys:

```text
MONGODB_URI=mongodb+srv://<encoded-user>:<encoded-password>@<atlas-host>/?retryWrites=true&w=majority&appName=<app-name>
MONGODB_DATABASE=temporal_atlas
```

Create a protected environment file outside the repository. Keep only the two keys above in this deployment file. The repository's ignored `atlas-credentials.env` file is a local credential source and is not the deployment env-file format. In particular, do not pass it directly to `make kind-secret` if it contains separate `MONGODB_USERNAME` and `MONGODB_PASSWORD` entries. Kubernetes would add every env-file key to the server pods.

For example, create a private file using an editor or secret manager, then restrict its permissions:

```sh
umask 077
install -m 600 /dev/null "$HOME/temporal-mongodb-atlas.env"
${EDITOR:-vi} "$HOME/temporal-mongodb-atlas.env"
```

Paste the two keys and values into that file. Do not put real credentials in the command line. Do not commit the file. The `.gitignore` rule for `*.env` helps prevent accidental adds, but still check `git status` before committing.

## Prepare and install the Kubernetes deployment

For the repository's local evaluation cluster, use the Podman-backed kind setup. These commands create or reuse the local cluster, build and load the custom server image, prepare the chart, create the namespace and Kubernetes Secret, then install Temporal.

```sh
make kind-up
make kind-secret MONGO_ENV_FILE="$HOME/temporal-mongodb-atlas.env"
make kind-install
```

If the Kubernetes context has a different name, set `KUBE_CONTEXT` consistently for each Make command. `make kind-up` prepares the repository's default kind context. The Atlas allowlist must contain the public egress IP used by this cluster.

`kind-install` enables the schema Job. On first installation, that Job must connect to Atlas and complete before the Temporal server roles start. If it fails, inspect the Job and server pod events and logs, correct network access, credentials, or permissions, then retry the Helm install.

For another Kubernetes cluster, build and publish the server image to a registry reachable from its nodes, then follow the image and Helm instructions in the [Kubernetes deployment guide](kubernetes-deployment.md). Set the Secret in the same namespace as the Temporal release. The repository has not published a release image or digest yet.

## Verify the deployment

Check that the schema Job and all Temporal role pods have completed startup:

```sh
kubectl --context kind-temporal-mongodb -n temporal get deployments,pods,services,jobs
kubectl --context kind-temporal-mongodb -n temporal get events --sort-by=.lastTimestamp
```

The schema Job name is release-prefixed. Find it with `kubectl get jobs`, then inspect its logs. Check the frontend and schema Job logs for authentication, DNS, TLS, timeout, or authorization errors. Do not include credential-bearing connection strings when sharing logs.

Forward the frontend and run the health check:

```sh
make kind-port-forward
```

In another terminal, run the workflow smoke:

```sh
make synthetic-workflow SMOKE_TARGET=kind
```

Then use Temporal CLI to list and describe the workflow and confirm it appears in visibility. Restart one server pod and repeat the checks to confirm data remains available after process restart. Record the Atlas tier and MongoDB version, Temporal and Go versions, chart and Kubernetes versions, and the outcomes in the compatibility record before using the result as release evidence.

## Upgrade and recovery limits

The current schema is version 1. Stop all Temporal writers before a schema upgrade, take and verify an appropriate Atlas backup, then run the schema Job as part of the reviewed upgrade. The plugin has no verified rolling schema upgrade path. There is no automatic downgrade. Review the [operations guide](operations.md) before upgrading or planning recovery.

An Atlas Free cluster has tier-specific resource, network, and backup limits. Do not use this evaluation setup for data that requires a recovery guarantee. The deployment still needs separate validation for sustained load, network interruption, database failover, backup restore, ownership transfer, rolling upgrades, and production-scale capacity.
