# Temporal MongoDB Persistence

An independently maintained MongoDB persistence backend for Temporal Server. This repository currently contains project scaffolding. Persistence store implementation has not started.

## Local development

Use [mise](https://mise.jdx.dev/) to install the Go and lint tools pinned by this project, then read the [local development guide](docs/local-development.md) for the Go workspace with a sibling Temporal checkout.

```sh
mise install
make setup
```

Run the scaffolding checks with `make format`, `make lint`, `make test`, and `make build`. The development MongoDB replica set is started with `docker compose up -d` and stopped with `docker compose down`.

See [IMPLEMENTATION_PLAN.md](IMPLEMENTATION_PLAN.md), [CONTRIBUTING.md](CONTRIBUTING.md), and the [Apache License 2.0](LICENSE).
