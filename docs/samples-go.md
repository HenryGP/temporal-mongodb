# Run Temporal Go samples against MongoDB persistence

This guide connects the upstream [Temporal Go SDK samples](https://github.com/temporalio/samples-go) to the custom Temporal Server from this repository. SDK workers and starters connect to the Temporal frontend; they do not connect to MongoDB directly. Workflow state, tasks, history, and visibility therefore go through the custom server and its MongoDB stores.

## Start the MongoDB-backed server

Follow [Deploy the custom server locally](local-development.md#deploy-the-custom-server-locally). Use a dedicated database such as `temporal_samples`, initialize that database, and keep the custom server running on `127.0.0.1:7233`. Do not start `temporal server start-dev` for this test: it is a separate server and would not exercise this plugin.

Keep the sample source in a separate checkout from the plugin:

```sh
cd ..
git clone https://github.com/temporalio/samples-go.git
cd samples-go
git rev-parse --short HEAD
```

Record the samples commit and the plugin's Temporal Server version with test results. The upstream `main` tree inspected for this guide was commit `3e0f136`; its root module declares Go 1.26.10 and Temporal Go SDK 1.53.0. This plugin's stable server integration target is Temporal Server v1.33.0, so a newer sample can call SDK features that the pinned server does not implement. Build success alone does not establish feature compatibility.

## Check and run a basic sample

Use Go 1.27.5 from the plugin toolchain or another Go version accepted by the sample module. First run the sample repository's Go tests and build commands. These validate the examples' code; they do not use Temporal persistence:

```sh
go test ./...
make bins
```

On a new empty database, the custom server registers `default` on startup with three days of retention. If the database already contains any user Namespace, the server leaves all namespaces unchanged; create `default` manually with the [Temporal CLI](https://docs.temporal.io/cli/setup-cli) if that is what the samples need:

```sh
temporal operator namespace create --namespace default --address 127.0.0.1:7233
```

The Temporal CLI namespace command is documented in the [operator command reference](https://docs.temporal.io/cli/command-reference/operator). The Namespace is stored through the plugin's MongoDB-backed namespace store.

Run the Hello World worker in one terminal and leave it running:

```sh
TEMPORAL_ADDRESS=127.0.0.1:7233 TEMPORAL_NAMESPACE=default \
  go run ./helloworld/worker
```

Start the workflow in another terminal:

```sh
TEMPORAL_ADDRESS=127.0.0.1:7233 TEMPORAL_NAMESPACE=default \
  go run ./helloworld/starter
```

The upstream worker and starter use the SDK environment configuration. Other samples construct `client.Options` directly; their default HostPort is also `localhost:7233`. Follow each sample's own README for its worker, starter, task queue, arguments, namespace setup, and expected lifetime. Usually start the worker before the starter. Run samples one at a time in the dedicated database to avoid collisions between fixed workflow IDs, schedules, namespaces, and task queues. Stop a worker with Ctrl-C after its example finishes.

The basic Hello World pair was run successfully from samples-go commit `3e0f136` against the custom Temporal Server v1.33.0/MongoDB 8.0.40 setup using a disposable MongoDB database and a registered `default` Namespace. The run started `helloworld/worker`, then `helloworld/starter`, which completed with `Hello Temporal!`; the temporary server and database were removed afterward.

For samples using custom Search Attributes, run their registration setup before starting workflows and check the sample's expected types. Search Attribute registration is server metadata; workflow executions and visibility records are persisted through MongoDB. For samples creating multiple namespaces, allow the sample to register them or create them through the server first.

## Sort examples by prerequisites

Many examples use the local frontend with no change. Others need extra setup:

| Example group | Local-server fit | Additional needs |
| --- | --- | --- |
| Basic workflows, activities, retries, signals, queries, updates, timers, child workflows, selectors, schedules, and worker/task-queue examples | Good first candidates | Run each documented worker/starter pair against `127.0.0.1:7233`. |
| Search Attributes | Supported path to check visibility | Register custom attribute names and types first; verify the sample's query expectations. |
| Nexus and standalone Nexus examples | Candidate for local testing | Some use multiple namespaces or newer Nexus APIs. Run one README scenario at a time and record any server-version feature gap. |
| External storage and codec examples | Can run locally | Start the sample's mock S3 service and, when needed, its codec server in separate terminals. |
| mTLS and API-key examples: `helloworldmtls`, `dynamicmtls`, `helloworld-apiKey` | Not supported by the checked-in local server configuration | The local config has no frontend TLS or API-key authorization. These examples need a separately configured secured server and test certificates/credentials. |
| JWT auth, GCP Cloud Run, Lambda, Google ADK, and Datadog samples | Not a local-only run | Require their respective auth setup, cloud account/service, model credentials, or telemetry account. |
| Temporal fixtures | Keep separate from ordinary sample runs | These are internal edge-case and bug-reporting examples. Use a disposable database because some create unusual or long-lived workflow state. |

The current upstream sample repository contains a root Go module plus separate `codec-server` and `grpc-proxy` modules. `go test ./...` from the root does not recurse into nested modules. Check and test those modules separately when their examples are in scope. The upstream Makefile's `make test` runs Go tests, generally with SDK test environments; it is not an end-to-end MongoDB test.

## Check persistence and visibility

After a workflow completes, query it through a sample client or the Temporal CLI pointed at `127.0.0.1:7233`. For Search Attribute examples, list or query workflows and confirm the registered fields and values are returned. The server is configured to use MongoDB for both core persistence and visibility, so these runs exercise both plugin factories.

Do not treat compiling every sample or passing the sample repository's unit tests as proof that all examples are compatible with Temporal Server v1.33.0 or this plugin. Track each executed worker/starter scenario, exact sample commit, extra services, and outcome. Cloud-auth examples and server-version-specific APIs need their own validated setup.
