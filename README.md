# Temporal MongoDB Persistence

An independently maintained MongoDB persistence backend for Temporal Server. The project includes schema initialization and initial shard, namespace, cluster metadata, classic and fair matching, legacy queues, Queue V2, and Nexus endpoint stores; the other persistence stores and server integration are under development.

## Local development

Use [mise](https://mise.jdx.dev/) to install the Go and lint tools pinned by this project, then follow the [local development guide](docs/local-development.md) to work with a sibling Temporal Server checkout.

```sh
mise install
make setup
```

Run the project checks with `make format`, `make lint`, `make test`, and `make build`. Start the development MongoDB replica set with `make podman-up` and stop it with `make podman-down`.

See the [Temporal integration design](docs/temporal-integration.md), [implementation plan](IMPLEMENTATION_PLAN.md), [contribution guide](CONTRIBUTING.md), and [Apache License 2.0](LICENSE).
