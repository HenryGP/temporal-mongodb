# Temporal MongoDB Persistence

An independently maintained MongoDB persistence backend for Temporal Server. The project includes a custom server entry point, schema initialization, and MongoDB stores for core persistence and visibility. The local integration configuration uses MongoDB for both. Factory-backed persistence suites and isolated server workflow, restart, visibility, replication, and DLQ recovery checks pass; broader failure and operational validation remains in progress.

> **Experimental: not production grade.** Despite the extensive tests, this plugin is not recommended for production use or for data you cannot afford to lose. Failure recovery, rolling upgrades, and production-scale workloads have not been sufficiently validated. See the [implementation plan](IMPLEMENTATION_PLAN.md) for the current verification status and outstanding work.

This project began as a personal experiment, developed in the author's spare time outside work with the assistance of OpenAI Codex. It is an independent community project and is not affiliated with or endorsed by Temporal or MongoDB. Contributions are welcome from people around the world. Maintenance, reviews, and support are provided on a best-effort basis, with no guaranteed response times or release schedule.

## Local development

Use [mise](https://mise.jdx.dev/) to install the Go and lint tools pinned by this project, then follow the [local development guide](docs/local-development.md) to work with a sibling Temporal Server checkout.

```sh
mise install
make setup
```

Run the project checks with `make format`, `make lint`, `make test`, and `make build`. Start the development MongoDB replica set with `make podman-up` and stop it with `make podman-down`.

## Quickstart

For a local MongoDB backing database, use the [local development guide](docs/local-development.md). To run the Kubernetes deployment with a cloud-hosted MongoDB Atlas database, follow the [Atlas and Kubernetes guide](docs/atlas-kubernetes-deployment.md). The Atlas path is an evaluation setup and has additional network and tier limits.

See the [Temporal integration design](docs/temporal-integration.md), [deployment and operations guide](docs/operations.md), [Kubernetes deployment path and gaps](docs/kubernetes-deployment.md), [samples-go local-server guide](docs/samples-go.md), [implementation plan](IMPLEMENTATION_PLAN.md), [development compatibility record](docs/compatibility.md), [contribution guide](CONTRIBUTING.md), and [Apache License 2.0](LICENSE).
