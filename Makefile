.PHONY: setup format lint test build docker-up docker-down hooks

setup:
	mise install

format:
	mise exec -- gofmt -w $$(find . -name '*.go' -not -path './vendor/*')
	mise exec -- goimports -w $$(find . -name '*.go' -not -path './vendor/*')

lint:
	GOWORK=off mise exec -- golangci-lint run

test:
	GOWORK=off go test ./...

build:
	GOWORK=off go build ./...

docker-up:
	docker compose up -d

docker-down:
	docker compose down

hooks:
	pre-commit install
