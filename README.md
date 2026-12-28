# Temporal MongoDB Persistence

An independently maintained MongoDB persistence backend for Temporal Server. The project includes a custom server entry point, schema initialization, and MongoDB stores for core Temporal persistence. PostgreSQL is used for visibility. Store-level suites and selected server workflows pass locally; broader workflow, failure, and operational validation remains in progress.

## Local development

Use [mise](https://mise.jdx.dev/) to install the Go and lint tools pinned by this project, then follow the [local development guide](docs/local-development.md) to work with a sibling Temporal Server checkout.

```sh
mise install
make setup
```

Run the project checks with `make format`, `make lint`, `make test`, and `make build`. Start the development MongoDB replica set with `make podman-up` and stop it with `make podman-down`.

See the [Temporal integration design](docs/temporal-integration.md), [implementation plan](IMPLEMENTATION_PLAN.md), [development compatibility record](docs/compatibility.md), [contribution guide](CONTRIBUTING.md), and [Apache License 2.0](LICENSE).
