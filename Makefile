.PHONY: setup format lint test build docker-up docker-down hooks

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

docker-up:
	docker compose up -d

docker-down:
	docker compose down

hooks:
	pre-commit install
