# Local development with a Go workspace

This guide uses two independent Git repositories and Go modules. The workspace lets Go build the MongoDB plugin against a local Temporal checkout while you work across both projects. It does not combine their Git histories or module releases.

## Prerequisites

- Go 1.27.4 or newer compatible with the checked-out Temporal revision. The current Temporal checkout's `go.mod` declares `go 1.27.4`.
- Git access to `github.com/temporalio/temporal` and your private `github.com/HenryGP/temporal-mongodb` repository.
- A MongoDB replica set for persistence integration work. The initial server setup can use an existing SQL visibility store.

Check the installed toolchain with `go version`. If `go` is not found, install a Go release compatible with the Temporal `go` directive before continuing.

## Clone the repositories

Keep both checkouts as siblings. For example:

```sh
mkdir -p ~/github/temporal-dev/temporal-dev
cd ~/github/temporal-dev/temporal-dev
git clone https://github.com/temporalio/temporal.git
git clone git@github.com:HenryGP/temporal-mongodb.git
```

If the Temporal source already exists at `~/github/temporal-dev/temporal-dev/temporal`, skip its clone. The plugin repository is private, so authenticate with GitHub before cloning it.

The expected layout is:

```text
~/github/temporal-dev/temporal-dev/
├── temporal/
│   ├── go.mod
│   └── common/testx/go.mod
└── temporal-mongodb/
    └── go.mod
```

The plugin's module path is `github.com/HenryGP/temporal-mongodb`. Its `go.mod` pins a released Temporal Server version for standalone builds. During local development, the workspace selects the local Temporal checkout instead.

## Create a workspace outside both repositories

Create a workspace file in the common parent directory:

```sh
cd ~/github/temporal-dev/temporal-dev
go work init ./temporal ./temporal-mongodb
go work use ./temporal/common/testx
```

The third module is needed by this Temporal checkout because the root `temporal/go.mod` contains `replace go.temporal.io/testx => ./common/testx`. Go workspace module selection does not automatically apply a dependency module's `replace` directives, so explicitly adding `common/testx` makes that local module available when resolving Temporal's test dependencies.

The generated `~/github/temporal-dev/temporal-dev/go.work` should list these modules:

```text
./temporal
./temporal/common/testx
./temporal-mongodb
```

Keep `go.work` and `go.work.sum` outside both Git repositories. They describe your machine's combined development environment and should not be committed to either project.

Check that Go sees the workspace:

```sh
go env GOWORK
go work edit -json
```

`GOWORK` should resolve to `~/github/temporal-dev/temporal-dev/go.work`. If it does not, check that the shell's current directory is under `~/github/temporal-dev/temporal-dev` and that no `GOWORK` environment variable points elsewhere.

## Develop across the module boundary

From the plugin repository, ordinary Go commands use the workspace automatically:

```sh
cd ~/github/temporal-dev/temporal-dev/temporal-mongodb
go list -m
go list ./...
go test ./...
go build ./cmd/temporal-server
```

At the beginning, some commands will fail until the plugin module and server entry point have been implemented. `go list -m` should show the local paths for `go.temporal.io/server` and `go.temporal.io/testx` when the workspace is active.

From the Temporal checkout, you can still run commands against Temporal itself. The workspace only changes how the Go command resolves modules; it does not make the MongoDB plugin a dependency of the standard Temporal server binary.

If an upstream interface changes, edit or inspect it in `~/github/temporal-dev/temporal-dev/temporal`, then build the plugin in its own repository. Compile-time interface assertions in the plugin should expose any incompatibility promptly.

## Keep releases independent

The plugin's committed `go.mod` and `go.sum` remain the source of truth for consumers. Keep the Temporal Server dependency pinned to a tested version there. The workspace provides local module selection only while `go.work` is active.

Before validating a release or reproducing a clean consumer build, disable workspace selection:

```sh
cd ~/github/temporal-dev/temporal-dev/temporal-mongodb
GOWORK=off go list -m all
GOWORK=off go build ./cmd/temporal-server
```

This confirms that the module builds from its declared dependencies and does not accidentally depend on uncommitted changes in the sibling Temporal checkout. CI should also use `GOWORK=off` and the versions declared in `go.mod`.

When ready to adopt a newer Temporal release, update the plugin's `go.mod`, run its persistence conformance and integration checks against that release, and record the result in the compatibility documentation. Keep those dependency updates in the plugin repository's Git history.

## Common workspace maintenance

After cloning a module to the sibling layout, add it with:

```sh
cd ~/github/temporal-dev/temporal-dev
go work use ./module-directory
```

To inspect workspace modules:

```sh
go work edit -json
```

To temporarily run without workspace resolution:

```sh
GOWORK=off go list -m all
```

To remove workspace use from the current shell, set `GOWORK=off` for the command. Do not edit either repository's `go.mod` merely to make local workspace resolution work.

## Links

- [Go multi-module workspace tutorial](https://go.dev/doc/tutorial/workspaces)
- [Go Modules Reference: workspaces](https://go.dev/ref/mod#workspaces)
