.PHONY: run-api run-worker test race vet fmt build up down logs

run-api:
	go run ./cmd/api

run-worker:
	go run ./cmd/worker

test:
	go test ./...

race:
	go test -race ./...

vet:
	go vet ./...

fmt:
	gofmt -w $$(find . -name '*.go' -not -path './vendor/*')

build:
	go build ./cmd/api ./cmd/worker

up:
	docker compose up --build -d

down:
	docker compose down

logs:
	docker compose logs -f api worker
