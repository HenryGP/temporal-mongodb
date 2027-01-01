.PHONY: help setup format lint test test-integration test-upstream-history test-upstream-execution test-upstream-queue-v2 test-upstream-matching test-upstream-legacy-queue build server-image dev-server podman-up podman-ui-up podman-down hooks kind-setup kind-build kind-up kind-secret kind-install kind-uninstall kind-down kind-port-forward helm-prepare helm-check synthetic-workflow

PODMAN_COMPOSE ?= podman-compose
SERVER_IMAGE ?= temporal-mongodb-server:dev
KIND_CLUSTER_NAME ?= temporal-mongodb
KUBE_CONTEXT ?= kind-$(KIND_CLUSTER_NAME)
HELM_BIN ?= helm
HELM_CHART_DIR ?= .build/temporal-chart
HELM_RELEASE ?= temporal
K8S_NAMESPACE ?= temporal
TEMPORAL_ADDRESS ?= localhost:7233
TEMPORAL_NAMESPACE ?= default
SMOKE_TARGET ?= local-server
SMOKE_ARGS ?=

help:
	@echo "Local Temporal: make dev-server; make synthetic-workflow SMOKE_TARGET=local-server; make podman-down"
	@echo "kind prep:     make kind-up"
	@echo "kind install:  make kind-secret MONGO_ENV_FILE=/path/to/temporal-mongodb.env; make kind-install"
	@echo "kind smoke:    make kind-port-forward (separate terminal), then make synthetic-workflow SMOKE_TARGET=kind"
	@echo "kind teardown: make kind-uninstall (release only); make kind-down (delete entire kind cluster)"
	@echo "Chart checks:  make helm-check"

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

# Prepare the disposable Podman-backed kind cluster and local server image.
kind-setup:
	KIND_CLUSTER_NAME=$(KIND_CLUSTER_NAME) scripts/setup-kind-cluster.sh

kind-build: server-image
	KIND_CLUSTER_NAME=$(KIND_CLUSTER_NAME) SERVER_IMAGE=$(SERVER_IMAGE) scripts/kind-load-server-image.sh

kind-up:
	$(MAKE) kind-setup
	$(MAKE) kind-build
	$(MAKE) helm-check
	@echo "kind is ready; Temporal is not installed. Run make kind-install after creating the MongoDB Secret."

helm-prepare:
	scripts/prepare-temporal-helm-chart.sh $(HELM_CHART_DIR)

helm-check: helm-prepare
	HELM_BIN=$(HELM_BIN) scripts/check-temporal-helm-render.sh $(HELM_CHART_DIR)

# MONGO_ENV_FILE must be a protected env file with MONGODB_URI and MONGODB_DATABASE.
kind-secret:
	@test -n "$(MONGO_ENV_FILE)" || { echo "set MONGO_ENV_FILE=/path/to/protected/temporal-mongodb.env" >&2; exit 2; }
	@test -f "$(MONGO_ENV_FILE)" || { echo "MongoDB env file not found: $(MONGO_ENV_FILE)" >&2; exit 2; }
	kubectl --context=$(KUBE_CONTEXT) create namespace $(K8S_NAMESPACE) --dry-run=client -o yaml | kubectl --context=$(KUBE_CONTEXT) apply -f -
	kubectl --context=$(KUBE_CONTEXT) -n $(K8S_NAMESPACE) create secret generic temporal-mongodb-credentials --from-env-file="$(MONGO_ENV_FILE)" --dry-run=client -o yaml | kubectl --context=$(KUBE_CONTEXT) apply -f -

# This starts Temporal in kind. Requires a reachable MongoDB Secret in the namespace.
kind-install: helm-check
	@kubectl --context=$(KUBE_CONTEXT) -n $(K8S_NAMESPACE) get secret temporal-mongodb-credentials >/dev/null
	@image="$(SERVER_IMAGE)"; image="$${image#localhost/}"; \
	repository="$${image%:*}"; tag="$${image##*:}"; \
	if [ "$$repository" = "$$image" ]; then tag=latest; fi; \
	$(HELM_BIN) --kube-context $(KUBE_CONTEXT) upgrade --install $(HELM_RELEASE) $(HELM_CHART_DIR) --namespace $(K8S_NAMESPACE) --values examples/helm/values-mongodb.yaml --set-string "server.image.repository=$$repository" --set-string "server.image.tag=$$tag" --wait --timeout 10m

kind-uninstall:
	$(HELM_BIN) --kube-context $(KUBE_CONTEXT) uninstall $(HELM_RELEASE) --namespace $(K8S_NAMESPACE)

# Deletes the named kind cluster and all Kubernetes resources stored inside it.
kind-down:
	KIND_EXPERIMENTAL_PROVIDER=podman kind delete cluster --name $(KIND_CLUSTER_NAME)

kind-port-forward:
	kubectl --context=$(KUBE_CONTEXT) -n $(K8S_NAMESPACE) port-forward svc/$(HELM_RELEASE)-frontend 7233:7233

synthetic-workflow:
	scripts/run-synthetic-workflow.sh $(SMOKE_TARGET) $(TEMPORAL_ADDRESS) $(TEMPORAL_NAMESPACE) $(SMOKE_ARGS)

hooks:
	pre-commit install
