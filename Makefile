.PHONY: setup format lint test test-integration test-upstream-history test-upstream-execution test-upstream-queue-v2 test-upstream-matching test-upstream-legacy-queue build server-image dev-server podman-up podman-ui-up podman-down hooks

PODMAN_COMPOSE ?= podman-compose
SERVER_IMAGE ?= temporal-mongodb-server:dev

setup:
	mise install

format:
	mise exec -- golangci-lint fmt

lint:
	GOWORK=off mise exec -- golangci-lint run

test:
	GOWORK=off mise exec -- go test ./...

test-integration:
	@if [ -z "$$MONGODB_TEST_URI" ]; then echo "MONGODB_TEST_URI is required" >&2; exit 1; fi
	GOWORK=off mise exec -- go test -tags 'test_dep integration' -count=1 -v ./mongodb

test-upstream-history:
	@if [ -z "$$MONGODB_TEST_URI" ]; then echo "MONGODB_TEST_URI is required" >&2; exit 1; fi
	GOWORK=off mise exec -- go test -tags 'test_dep integration' -run '^TestUpstreamHistorySuite$$' -count=1 -v ./mongodb

test-upstream-execution:
	@if [ -z "$$MONGODB_TEST_URI" ]; then echo "MONGODB_TEST_URI is required" >&2; exit 1; fi
	GOWORK=off mise exec -- go test -tags 'test_dep integration' -run '^TestMongoExecution(MutableState|Task)Suite$$' -count=1 -v ./mongodb

test-upstream-queue-v2:
	@if [ -z "$$MONGODB_TEST_URI" ]; then echo "MONGODB_TEST_URI is required" >&2; exit 1; fi
	GOWORK=off mise exec -- go test -tags 'test_dep integration' -run '^TestUpstreamQueueV2Suite$$' -count=1 -v ./mongodb

test-upstream-matching:
	@if [ -z "$$MONGODB_TEST_URI" ]; then echo "MONGODB_TEST_URI is required" >&2; exit 1; fi
	GOWORK=off mise exec -- go test -tags 'test_dep integration' -run '^TestUpstreamMatching$$' -count=1 -v ./mongodb

test-upstream-legacy-queue:
	@if [ -z "$$MONGODB_TEST_URI" ]; then echo "MONGODB_TEST_URI is required" >&2; exit 1; fi
	GOWORK=off mise exec -- go test -tags 'test_dep integration' -run '^TestUpstreamLegacyQueue$$' -count=1 -v ./mongodb

build:
	GOWORK=off mise exec -- go build ./...

server-image:
	podman build -f Dockerfile.server -t $(SERVER_IMAGE) .

dev-server:
	scripts/start-dev-server.sh

podman-up:
	$(PODMAN_COMPOSE) up -d

podman-ui-up:
	$(PODMAN_COMPOSE) up -d temporal-ui

podman-down:
	$(PODMAN_COMPOSE) down

hooks:
	pre-commit install
