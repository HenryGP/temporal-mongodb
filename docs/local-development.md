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

The command requires `MONGODB_TEST_URI`, disables Go's test result cache, and displays individual test results. The integration tests create and remove uniquely named temporary databases on the MongoDB server specified by that URI. Use a development server with permissions to create and drop those test databases. These checks cover the currently implemented operations; they do not prove full Temporal compatibility.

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

The custom server binary and `config/development-mongodb.yaml` are intended for local integration testing. MongoDB core schema initialization must finish first. Create a separate PostgreSQL visibility database and install the pinned Temporal v1.33 PostgreSQL v12 visibility schema using Temporal's schema tooling. Set `POSTGRES_PASSWORD`, and set `POSTGRES_USER`, `POSTGRES_ADDRESS`, `MONGODB_URI`, and `MONGODB_DATABASE` when the defaults do not match the local setup. The sample binds services to localhost and is not production configuration. For an existing empty `temporal_visibility` PostgreSQL database and the sibling pinned Temporal checkout, the schema can be initialized with Temporal's SQL tool (adjust the host, port and user for your database):

```sh
export SQL_HOST=127.0.0.1 SQL_PORT=5432 SQL_USER=temporal SQL_PLUGIN=postgres12 SQL_DATABASE=temporal_visibility
export SQL_PASSWORD="$POSTGRES_PASSWORD"
GOWORK=off mise exec -- go -C ../temporal run -mod=readonly ./cmd/tools/sql setup-schema -v 0.0
GOWORK=off mise exec -- go -C ../temporal run -mod=readonly ./cmd/tools/sql update-schema -d ./schema/postgresql/v12/visibility/versioned
```

These schema commands write to the specified PostgreSQL database; check the target and use a backup before operating on an existing database. The custom server binary can be built without starting it:

```sh
GOWORK=off mise exec -- go build -o /tmp/temporal-mongodb-server ./cmd/temporal-server
```

Once explicitly authorized to run Temporal, use the built binary with `-config-file config/development-mongodb.yaml`. An isolated local smoke run has verified server startup, selected workflow behavior, a PostgreSQL visibility query, and one restart recovery scenario. Broader workflows, replication, failures, and operations remain to be tested.

Run all store-level upstream suites and focused checks against the replica set with:

```sh
MONGODB_TEST_URI='mongodb://localhost:27017/?replicaSet=rs0&directConnection=true' \
  GOWORK=off mise exec -- go test -tags 'test_dep integration' -count=1 ./...
```

The isolated primary failover check uses three temporary Podman MongoDB containers and a separate replica set. It steps down that set's primary, checks a workflow mutation and shard fencing after election, then removes only its own containers and network. It does not use or remove the development database volume. It requires at least 4 GiB assigned to the Podman machine; the script checks this before creating containers:

```sh
scripts/test-podman-failover.sh
```

A quiescent logical backup/restore smoke test creates two uniquely named temporary databases and removes them and its archive afterward. It verifies a schema marker, an execution record, and an index; it does not prove a consistent backup during concurrent writes:

```sh
scripts/test-podman-backup.sh
```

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

To verify the pinned PostgreSQL visibility schema independently, without starting Temporal Server, run:

```sh
scripts/test-podman-postgres-visibility.sh
```

This builds the pinned Temporal SQL tool in a temporary directory, creates a memory-limited PostgreSQL 16 container, installs the visibility schema, and removes that container and its temporary data. The check passed with PostgreSQL 16.16; it does not exercise server visibility operations.

With authorization to start a local Temporal Server, the isolated smoke and restart-recovery checks can be run with:

```sh
scripts/test-temporal-integration.sh
```

The script requires the local Podman MongoDB replica set and unused localhost ports from the sample configuration. It creates a unique temporary MongoDB database and a memory-limited PostgreSQL container, installs the pinned visibility schema, starts the server, runs the checks, restarts the server for recovery verification, and removes its temporary resources. It does not push code or modify the development database.

With authorization to run two local Temporal clusters, the isolated namespace and workflow-history replication and failover check can be run with:

```sh
scripts/test-temporal-replication.sh
```

The script creates two temporary MongoDB databases and a memory-limited PostgreSQL container with separate visibility databases, starts two servers on distinct localhost ports, and removes those temporary resources. It tests synthetic DLQ admin read and purge, then uses a separate test-only standby binary and scoped fault hooks to verify failure-generated namespace and default history DLQ V2 tasks and merge recovery. The normal server binary does not contain those hooks. It requires the ports listed in the script to be free and sufficient host memory for both servers.

To test the legacy history DLQ, which also disables transition history for this isolated run, use:

```sh
TEMPORAL_TEST_DLQ_MODE=v1 scripts/test-temporal-replication.sh
```

The pinned Temporal v1.33 legacy DLQ read handler failed on a versioned-transition task when legacy DLQ was forced while transition history remained enabled. The default DLQ V2 failure-and-merge test passed separately.
