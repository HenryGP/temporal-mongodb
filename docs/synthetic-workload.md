# Synthetic workflow smoke workload

`scripts/run-synthetic-workflow.sh` starts a short-lived Temporal SDK worker in the current process, starts one workflow, and exits after the workflow completes. The workflow schedules three activities (`prepare`, `process`, `verify`) on the same task queue. Each activity waits briefly and prints a start/completion line, making the execution visible in the terminal and in Temporal workflow history.

The `TARGET` argument is a label only. It is included in terminal output, activity logs, and the unique workflow ID; it does not select or start a server. The address and namespace arguments select the Temporal endpoint:

```sh
scripts/run-synthetic-workflow.sh TARGET [ADDRESS] [NAMESPACE] [additional synthetic-workload flags...]
```

Examples:

```sh
# Local custom server on localhost:7233
scripts/run-synthetic-workflow.sh local-server

# kind server through kubectl port-forward
scripts/run-synthetic-workflow.sh kind localhost:7233

# Another deployment exposed through a local port-forward
scripts/run-synthetic-workflow.sh port-forward localhost:8233 default

# Reachable frontend endpoint, with a different namespace and longer activities
scripts/run-synthetic-workflow.sh staging temporal.example.test:7233 staging --activity-delay 2s
```

For kind, keep this command running in a separate terminal first:

```sh
kubectl -n temporal port-forward svc/temporal-frontend 7233:7233
```

For the local server, start it separately with `make dev-server`. The smoke script never starts Temporal Server. It assumes the target namespace already exists and the endpoint accepts an unsecured Temporal SDK connection. TLS and authentication flags are not implemented in this smoke tool.

A successful run prints the target/address/namespace, workflow ID, each activity start and completion, and the result. It also prints a `temporal workflow describe` command for follow-up. The workflow ID is unique for each invocation, and the worker stops after completion. Use `--activity-delay` to make the three steps easier to watch and `--timeout` to change the overall deadline.

The worker and workflow run in the same process, so this checks endpoint connectivity, workflow task dispatch, activity task dispatch, and result persistence through that process. It is a convenient smoke workload, not a server conformance or failover test.

## Make shortcuts

```sh
# Local server, once make dev-server is running
make synthetic-workflow SMOKE_TARGET=local-server

# kind, with make kind-port-forward running in another terminal
make synthetic-workflow SMOKE_TARGET=kind

# Override endpoint, namespace, or activity duration
make synthetic-workflow SMOKE_TARGET=staging TEMPORAL_ADDRESS=temporal.example.test:7233 TEMPORAL_NAMESPACE=staging SMOKE_ARGS="--activity-delay 2s"
```
