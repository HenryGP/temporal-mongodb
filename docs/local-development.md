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

This creates the `schema_metadata` collection and a `core` document with version `0`, a unique name index on `namespaces`, the initial namespace notification counter, and history, matching, legacy queue, and Queue V2 indexes. It is safe to repeat and rejects an existing different version without changing it. It refuses to recreate a missing counter when namespace records already exist. Version `0` is a scaffold marker, not a complete schema migration; the shard collection is created when first written and uses MongoDB's default `_id` index. Choose the database carefully; the command writes to it. Do not put credentials in checked-in configuration or shell history.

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

This also requires `MONGODB_TEST_URI` and uses a temporary database. It exercises the history implementation through a test-only adapter and Temporal's execution manager; it does not exercise the unfinished execution store or start a Temporal server. The upstream suite deliberately creates corrupted history in some cases and checks for data-loss errors, so its verbose output may contain expected `Potential data loss` log entries even when the suite passes.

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
