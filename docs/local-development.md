# Local development with a Go workspace

This guide describes working across two independent Go modules: this repository and a local checkout of Temporal Server. A Go workspace lets the plugin build against the local Temporal source while preserving separate repositories and release histories.

## Prerequisites

- Go 1.27.5, as required by the initial Temporal Server v1.33.0 compatibility anchor.
- Git access to this repository and `https://github.com/temporalio/temporal.git`.
- mise, Podman, and `podman-compose` for the project toolchain and local MongoDB replica set.

On macOS, Podman runs containers inside a Linux virtual machine. Start that machine with `podman machine start` when it is stopped. Install `podman-compose` if it is not already available; for example, `python3 -m pip install --user podman-compose`. Ensure the user-level Python scripts directory is on `PATH`.

Check the Go toolchain with `go version`. The required Go version is declared by the selected Temporal Server version and this module's `go.mod`.

## Clone the repositories

Choose a parent directory for both checkouts. This example uses `~/src/temporal-dev` and HTTPS URLs. Replace the plugin URL with the URL for the clone or fork being used.

```sh
mkdir -p ~/src/temporal-dev
cd ~/src/temporal-dev
git clone https://github.com/temporalio/temporal.git
git clone https://github.com/OWNER/REPOSITORY.git temporal-mongodb
git -C temporal checkout --detach v1.33.0
```

Use a clean checkout of the pinned Temporal tag for the workspace. If an existing Temporal checkout contains local changes, create a separate worktree for v1.33.0 instead of switching that checkout.

The expected layout is:

```text
~/src/temporal-dev/
├── temporal/
│   ├── go.mod
│   └── common/testx/go.mod
└── temporal-mongodb/
    └── go.mod
```

The plugin module path is declared in this repository's `go.mod`. Its Temporal Server dependency is pinned to v1.33.0 for standalone builds. During local development, the workspace selects the local Temporal checkout at the same tag.

## Create the workspace

Create `go.work` in the common parent directory:

```sh
cd ~/src/temporal-dev
go work init ./temporal ./temporal-mongodb
go work use ./temporal/common/testx
```

The Temporal checkout currently has a local `go.temporal.io/testx` replacement in its root `go.mod`. Add `common/testx` to the workspace so Go can resolve that module while building dependent packages.

The workspace should contain these modules:

```text
./temporal
./temporal/common/testx
./temporal-mongodb
```

Keep `go.work` and `go.work.sum` in the common parent, outside both repositories. They describe the local development environment and should not be committed to either repository.

## Build the MongoDB-enabled server from local Temporal source

`cmd/temporal-server` is a small custom entry point that calls Temporal's upstream `temporal.NewServer` and registers this plugin's MongoDB factories for core persistence and visibility. It produces a separate server binary; the standard upstream binary does not load this plugin dynamically. Build against the pinned upstream source tag to keep the server APIs aligned with the plugin's `go.mod` dependency:

```sh
cd ~/src/temporal-dev
git -C temporal checkout --detach v1.33.0
cd temporal-mongodb
scripts/build-temporal-server.sh ../temporal /tmp/temporal-server-mongodb
```

The script checks that the supplied checkout is the Temporal Server Go module, then creates a temporary Go workspace containing the Temporal checkout, its `common/testx` replacement module, and this plugin. It builds `./cmd/temporal-server` and removes the temporary workspace on exit. It does not edit either checkout's `go.mod` or `go.sum`, and it does not start the server. If the output argument is omitted, the binary is written to `bin/temporal-server-mongodb` in the plugin checkout.

Use the MongoDB-only configuration already provided by this repository to run the binary after MongoDB is available and the schema is initialized:

```sh
cd ~/src/temporal-dev/temporal-mongodb
export MONGODB_URI='mongodb://localhost:27017/?replicaSet=rs0&directConnection=true'
/tmp/temporal-server-mongodb -config-file config/development-mongodb.yaml
```

The server process starts only when you run the final command. For development on a changed Temporal checkout, pass that checkout to the script; the build will then compile against its current source and may fail if its persistence interfaces no longer match this plugin.

Confirm the workspace is active:

```sh
go env GOWORK
go work edit -json
```

`GOWORK` should point to `~/src/temporal-dev/go.work`.

## Work in the plugin repository

Open `~/src/temporal-dev/temporal-mongodb` in an editor for routine plugin work. Open the common parent when editing or browsing both repositories together. From the plugin checkout, Go commands use the workspace automatically:

```sh
cd ~/src/temporal-dev/temporal-mongodb
mise install
go list -m
go build ./...
go test ./...
```

The workspace changes module resolution. It does not add the plugin as a dependency of the standard Temporal Server binary.

When a Temporal persistence interface changes, inspect it in `~/src/temporal-dev/temporal` and build the plugin against the local checkout. Compile-time interface assertions should identify incompatible changes.

## Check standalone builds

The committed `go.mod` and `go.sum` define dependencies for consumers. Disable the workspace to verify the plugin against those declared versions:

```sh
cd ~/src/temporal-dev/temporal-mongodb
GOWORK=off go list -m all
GOWORK=off go build ./...
```

CI uses `GOWORK=off` for the same reason. Before supporting a newer Temporal release, update the pinned dependency, Go toolchain, and container build image together. Run persistence conformance and integration checks, then record the tested versions in compatibility documentation.

## MongoDB development service

Start the local MongoDB replica set with:

```sh
make podman-up
```

Stop its containers with:

```sh
make podman-down
```

The named volume persists local MongoDB data. To remove that volume and its data, run `podman-compose down --volumes`.

## Initialize the schema marker

With the local Podman MongoDB replica set running, initialize the marker in the development database:

```sh
export MONGODB_URI='mongodb://localhost:27017/?replicaSet=rs0&directConnection=true'
GOWORK=off mise exec -- go run ./cmd/temporal-mongodb schema-init -database temporal
```

This creates the required indexes and metadata and upgrades the version-0 scaffold to schema version 1. It is safe to repeat: the marker advances only after the idempotent steps succeed, so an interrupted upgrade can be retried. It rejects unknown versions and refuses to recreate a missing counter when namespace records already exist. The shard collection is created when first written and uses MongoDB's default `_id` index. Choose the database carefully; the command writes to it. Do not put credentials in checked-in configuration or shell history.

Stop all version-0 writers before upgrading: older version-checking constructors reject version 1, but not every old store checks the marker. Rolling compatibility has not been verified. Back up the database before upgrading. There is no automatic downgrade; restore a consistent backup to return to the previous version. For an interrupted upgrade, correct the reported error and rerun schema initialization before starting writers.

To run the MongoDB integration tests against the local development server:

```sh
export MONGODB_TEST_URI='mongodb://localhost:27017/?replicaSet=rs0&directConnection=true'
make test-integration
```

The command requires `MONGODB_TEST_URI`, disables Go's test result cache, and displays individual test results. The integration tests create and remove uniquely named temporary databases on the MongoDB server specified by that URI. Use a development server with permissions to create and drop those test databases. These checks cover the currently implemented operations; they do not prove full Temporal compatibility. The GitHub Actions workflow does not provision MongoDB, so database integration tests are not exercised there. Run the versioned Podman replica-set checks below before changing a supported development target.

Run the MongoDB store integration suite against MongoDB 7.0 and 9.0 (the current development baseline also records 8.0.40) with:

```sh
scripts/test-podman-mongodb-compatibility.sh
```

To include the baseline in that run, set the images explicitly:

```sh
MONGODB_COMPAT_IMAGES='mongo:7.0 mongo:8.0.40 mongo:9.0' \
  scripts/test-podman-mongodb-compatibility.sh
```

The script creates a disposable Podman network and one-node replica set per image, runs all `mongodb` package tests with `test_dep` and `integration` tags, and removes only those temporary resources. It requires a running Podman machine with enough memory for one MongoDB container. It does not start a Temporal Server. The default tags resolve to the registry's current patch release; record `mongod --version` output when adding a compatibility result.

To check the published Temporal v1.34.0 release candidate against the current local MongoDB 8.0.40 replica set, copy the dependency files to a temporary directory and change only the Server module requirement there:

```sh
compat_dir=$(mktemp -d)
trap 'rm -rf "$compat_dir"' EXIT
cp go.mod "$compat_dir/temporal.mod"
cp go.sum "$compat_dir/temporal.sum"
GOWORK=off mise exec -- go mod edit -modfile="$compat_dir/temporal.mod" \
  -require=go.temporal.io/server@v1.34.0-171.0-rc.20261217112302
MONGODB_TEST_URI='mongodb://localhost:27017/?replicaSet=rs0&directConnection=true' \
  GOWORK=off mise exec -- go test -mod=mod -modfile="$compat_dir/temporal.mod" \
  -tags 'test_dep integration' -count=1 ./mongodb
```

This checks the plugin's store suite against the candidate's resolved dependencies. It does not run the custom Temporal Server or make the prerelease a supported deployment target. The test completed against v1.34.0-171.0-rc.20261217112302 and MongoDB 8.0.40.

Run the pinned upstream Temporal history suite separately with:

```sh
make test-upstream-history
```

This also requires `MONGODB_TEST_URI` and uses a temporary database. It exercises history through the factory and Temporal's execution manager; it does not start a Temporal server. The upstream suite deliberately creates corrupted history in some cases and checks for data-loss errors, so its verbose output may contain expected `Potential data loss` log entries even when the suite passes.

Run the upstream Queue V2 suite through the factory with:

```sh
make test-upstream-queue-v2
```

This also requires `MONGODB_TEST_URI` and creates and removes a temporary database. Neither test starts a Temporal Server.

## References

- [Go multi-module workspace tutorial](https://go.dev/doc/tutorial/workspaces)
- [Go Modules Reference: workspaces](https://go.dev/ref/mod#workspaces)

Run the upstream Nexus endpoint suite and the concurrent table-version check against the local MongoDB replica set:

```sh
MONGODB_TEST_URI='mongodb://localhost:27017/?replicaSet=rs0&directConnection=true' \
  GOWORK=off mise exec -- go test -tags 'test_dep integration' -run 'TestUpstreamNexusSuite|TestNexusConcurrentTableVersion' ./mongodb
```

These tests do not start a Temporal Server.

Run the upstream classic and fair matching suites through the factory:

```sh
export MONGODB_TEST_URI='mongodb://localhost:27017/?replicaSet=rs0&directConnection=true'
make test-upstream-matching
```

Run the upstream legacy queue suite through the factory:

```sh
export MONGODB_TEST_URI='mongodb://localhost:27017/?replicaSet=rs0&directConnection=true'
make test-upstream-legacy-queue
```

## Custom server preparation

The custom server binary and `config/development-mongodb.yaml` use MongoDB for core persistence and visibility. Initialize the selected MongoDB database first. Set `MONGODB_URI` and `MONGODB_DATABASE` when the defaults do not match the local setup. The sample binds services to localhost and is not production configuration. The custom server binary can be built without starting it:

```sh
GOWORK=off mise exec -- go build -o /tmp/temporal-mongodb-server ./cmd/temporal-server
```

### Deploy the custom server locally

For a one-command local start similar to Temporal CLI's development server, run this from the plugin repository:

```sh
make dev-server
```

This starts the Podman MongoDB replica set and [Temporal Web UI](https://docs.temporal.io/references/web-ui-environment-variables), builds the custom server from the pinned Go module dependency, initializes the selected MongoDB database, and runs Temporal in the foreground on port `7233`. Open the UI at **http://localhost:8080** after startup. Use a disposable database name for testing; schema initialization and server startup write to that database. Press Ctrl-C to stop the server. MongoDB and the UI stay running; stop them with `make podman-down` when finished. On macOS, start the Podman machine first if needed with `podman machine start`.

The default database is `temporal`. Set the database and MongoDB URI before starting to use another local database:

```sh
export MONGODB_URI='mongodb://localhost:27017/?replicaSet=rs0&directConnection=true'
export MONGODB_DATABASE='temporal_plugin_test'
make dev-server
```

To build against a separate local Temporal source checkout instead of the pinned module dependency, set `TEMPORAL_SERVER_DIR`:

```sh
TEMPORAL_SERVER_DIR=../temporal make dev-server
```

For a MongoDB instance that is already running outside this repo's Podman Compose setup, set `START_LOCAL_MONGODB=0`. The launcher starts only the Web UI container, then passes the URI and database environment variables to schema initialization and the server configuration:

```sh
START_LOCAL_MONGODB=0 MONGODB_URI='mongodb://localhost:27017/?replicaSet=rs0' \
  MONGODB_DATABASE=temporal_plugin_test make dev-server
```

On startup, the custom server checks the namespace store after its frontend becomes available. It waits up to one minute for the frontend. If it finds no user namespaces (the internal `temporal-system` namespace does not count), it registers `default` with three days of workflow retention. If any user namespace already exists, startup leaves the namespace store unchanged. This means existing databases do not get a new `default` namespace added automatically.

The Podman UI container connects to the host server through `host.containers.internal:7233`. To allow that connection while keeping Temporal's local service calls on `127.0.0.1:7233` working, `make dev-server` binds the frontend gRPC listener to `0.0.0.0`. The UI's browser port is published only on `127.0.0.1:8080`. The local UI disables the optional news feed, which embeds external blog content in a sandboxed frame. This is a local development configuration.

The default service set starts frontend, history, matching, and worker services. The frontend gRPC endpoint is `127.0.0.1:7233`. The standard Temporal Server binary does not load this plugin from YAML, so this workflow builds and runs the custom entry point.

### Inspect workflows with the Temporal CLI

The Temporal Web UI container is optional. To inspect executions without it, install the Temporal CLI on macOS and configure it to use the custom server's frontend:

```sh
brew install temporal
export TEMPORAL_ADDRESS='127.0.0.1:7233'
export TEMPORAL_NAMESPACE='default'
```

Keep `make dev-server` running in another terminal. These commands connect to that server and therefore exercise its MongoDB-backed persistence and visibility stores; they do not start a separate Temporal server. To execute a small workflow with three activities and see each step in the terminal, run `make synthetic-workflow SMOKE_TARGET=local-server`; see the [synthetic workflow smoke guide](synthetic-workload.md) for target labels and endpoint options.

List recent executions, or filter by status or workflow type:

```sh
temporal workflow list --limit 20
temporal workflow list --query "ExecutionStatus = 'Running'"
temporal workflow list --query "WorkflowType = 'YourWorkflowType'"
```

Use the exact Workflow ID and Run ID printed by `list` to inspect one execution and its event history:

```sh
export WORKFLOW_ID='your-workflow-id'
export RUN_ID='your-run-id'

temporal workflow describe --workflow-id "$WORKFLOW_ID" --run-id "$RUN_ID"
temporal workflow show --workflow-id "$WORKFLOW_ID" --run-id "$RUN_ID"
temporal workflow show --workflow-id "$WORKFLOW_ID" --run-id "$RUN_ID" --output json
```

`list` searches the Visibility store using Search Attribute filters. `query` is different: it calls a Query handler registered by the workflow code and returns that workflow's current in-memory state. For a workflow that defines a Query named `current_state`, for example:

```sh
temporal workflow query \
  --workflow-id "$WORKFLOW_ID" \
  --run-id "$RUN_ID" \
  --name 'current_state'
```

Workflow Query handlers must be implemented by the workflow and do not write to its history. To wait for and print a completed workflow's result, use `temporal workflow result --workflow-id "$WORKFLOW_ID" --run-id "$RUN_ID"`. See `temporal workflow --help` and the [Temporal CLI workflow command reference](https://docs.temporal.io/cli/command-reference/workflow) for additional flags, including pagination, JSON output, Signals, and Updates.

In a second terminal, repeat the MongoDB environment exports and run a workflow/visibility smoke test against the server:

```sh
export MONGODB_URI='mongodb://localhost:27017/?replicaSet=rs0&directConnection=true'
export MONGODB_DATABASE='temporal_plugin_test'
TEMPORAL_TEST_ADDRESS=127.0.0.1:7233 GOWORK=off mise exec -- \
  go test -tags server_integration -run '^TestServerWorkflowAndVisibility$' -count=1 -v ./integration
```

Stop the server with Ctrl-C. The database remains in the Podman volume so the same setup can be used to test restart recovery. Stop the local MongoDB containers with `make podman-down` when finished; this keeps the named database volume. The sample binds service and metrics endpoints to localhost and disables MongoDB authentication and TLS, so it is for local testing only. Follow the [deployment and security guidance](operations.md) for any non-local deployment.

For an automated isolated run that creates and removes its own database, starts the server, checks workflow and visibility behavior, restarts it, and checks recovery, use:

```sh
scripts/test-temporal-integration.sh
```

That script requires the development Podman MongoDB replica set and the sample's localhost ports to be unused. It does not alter the `temporal_plugin_test` database. For running Go SDK samples against the persistent custom server, see the [samples-go guide](samples-go.md). The separate replication script exercises MongoDB visibility on both clusters.

Run all store-level upstream suites and focused checks against the replica set with:

```sh
MONGODB_TEST_URI='mongodb://localhost:27017/?replicaSet=rs0&directConnection=true' \
  GOWORK=off mise exec -- go test -tags 'test_dep integration' -count=1 ./...
```

Run the MongoDB visibility query-conformance tests repeatedly against the same Podman replica set with:

```sh
MONGODB_TEST_URI='mongodb://localhost:27017/?replicaSet=rs0&directConnection=true' \
  GOWORK=off mise exec -- go test -tags integration -run '^TestMongoVisibility' -count=5 ./mongodb
```

These tests cover supported search-attribute types and operators, mapped custom attributes, missing values, system fields, counts and grouping, admin and CHASM visibility, malformed queries and tokens, concurrent pagination inserts, and concurrent conditional updates.

The isolated primary failover check uses three temporary Podman MongoDB containers and a separate replica set. It injects a visibility write-concern error and retries the idempotent write, runs 12 workers × 50 conditional visibility upserts during primary stepdown, injects an execution transaction `UnknownTransactionCommitResult` while the visibility workload is active, and verifies commit retry, final visibility versions, a workflow mutation, and shard fencing after election. It then removes only its own containers and network; it does not use or remove the development database volume. It requires a Podman machine configured with at least 4 GiB; the script checks the VM allocation (or available host memory) before creating containers:

```sh
scripts/test-podman-failover.sh
```

A live-write logical backup/restore smoke test creates two uniquely named temporary databases and a temporary archive, then runs `mongodump` while an insert-only writer is active. It waits for the writer to finish before restoring to the target, then checks the schema marker, execution record, index, 50,000 seed records, and checksums for every live-write record captured in the dump. This verifies that restored records are structurally consistent during concurrent inserts. `mongodump` against a live replica set without a coordinated snapshot does not guarantee a point-in-time-consistent backup across collections; use a supported snapshot/PITR procedure for recovery guarantees:

```sh
scripts/test-podman-backup.sh
```

Visibility query plans, collection/index growth, and a 10,000-record list/count microbenchmark can be reproduced with:

```sh
MONGODB_TEST_URI='mongodb://localhost:27017/?replicaSet=rs0&directConnection=true' \
  GOWORK=off mise exec -- go test -tags integration -run '^TestMongoVisibilityOperationalStats$' -count=1 -v ./mongodb
MONGODB_TEST_URI='mongodb://localhost:27017/?replicaSet=rs0&directConnection=true' \
  GOWORK=off mise exec -- go test -tags integration -run '^$' -bench '^BenchmarkMongoVisibilityQueries$' -benchtime=3s -count=1 ./mongodb
```

The recorded run used MongoDB 8.0.40 on an Apple M4. The ordered namespace listing examined 10,000 keys and documents. Equality on `Keyword01` used the wildcard index and examined 100 keys/documents for 100 matches. Case-insensitive `Text01` regex used the unique namespace/run index to visit all 10,000 records and filter to 100 matches. On this fixture, 1,000 additional visibility records grew collection data from 4.15 MB to 4.51 MB and reported index storage from 2.53 MB to 3.87 MB; MongoDB allocation and index page behavior make this a local observation, not a per-record storage estimate. List measured about 1.06 ms/op (378 KB/op); count about 0.90 ms/op (38 KB/op). This synthetic 10,000-record sample is not a production workload or capacity estimate.

A single-writer mutation microbenchmark can be reproduced with:

```sh
MONGODB_TEST_URI='mongodb://localhost:27017/?replicaSet=rs0&directConnection=true' \
  GOWORK=off mise exec -- go test -tags 'test_dep integration' -run '^$' -bench '^BenchmarkExecutionMutation$' -benchtime=3s ./mongodb
```

On 2026-12-28 this measured approximately 3.42 ms per mutation on an Apple M4 with the local single-node MongoDB 8.0.40 replica set. This small, sequential workload is not a capacity or server performance estimate. A four-writer synthetic comparison can be run with:

```sh
MONGODB_TEST_URI='mongodb://localhost:27017/?replicaSet=rs0&directConnection=true' \
  GOWORK=off mise exec -- go test -tags 'test_dep integration' -run '^$' -bench '^BenchmarkConcurrentExecutionMutation$' -benchtime=3s ./mongodb
```

On the same machine and replica set, the run completed approximately 282 mutations/second for four workflows sharing one shard, and 872 mutations/second across four shards. The measurements cover small mutations only; they are not per-operation latency percentiles or server capacity estimates.

The isolated MongoDB-only server smoke and restart-recovery checks can be run with:

```sh
scripts/test-temporal-integration.sh
```

The script requires the local Podman MongoDB replica set and unused localhost ports from the sample configuration. It creates a unique temporary MongoDB database, initializes both persistence and visibility indexes, starts the server, runs the checks, restarts the server for recovery verification, and removes its temporary database. It does not modify the development database.

The isolated namespace and workflow-history replication and failover check can be run with:

```sh
scripts/test-temporal-replication.sh
```

The script creates two temporary MongoDB databases, starts two servers on distinct localhost ports, and removes those temporary databases. It tests synthetic DLQ admin read and purge, then uses a separate test-only standby binary and scoped fault hooks to verify failure-generated namespace and default history DLQ V2 tasks and merge recovery. The normal server binary does not contain those hooks. It requires the ports listed in the script to be free and sufficient host memory for both servers.

To test the legacy history DLQ, which also disables transition history for this isolated run, use:

```sh
TEMPORAL_TEST_DLQ_MODE=v1 scripts/test-temporal-replication.sh
```

The pinned Temporal v1.33 legacy DLQ read handler failed on a versioned-transition task when legacy DLQ was forced while transition history remained enabled. The default DLQ V2 failure-and-merge test passed separately.
