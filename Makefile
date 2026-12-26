.PHONY: setup format lint test build podman-up podman-down hooks

PODMAN_COMPOSE ?= podman-compose

setup:
	mise install

format:
	mise exec -- golangci-lint fmt

lint:
	GOWORK=off mise exec -- golangci-lint run

test:
	GOWORK=off mise exec -- go test ./...

build:
	GOWORK=off mise exec -- go build ./...

podman-up:
	$(PODMAN_COMPOSE) up -d

podman-down:
	$(PODMAN_COMPOSE) down

hooks:
	pre-commit install
