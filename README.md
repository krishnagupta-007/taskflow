<div align="center">

# TaskFlow

### A fault-aware distributed job processing system built with Go

[![CI](https://github.com/krishnagupta-007/taskflow/actions/workflows/ci.yml/badge.svg)](https://github.com/krishnagupta-007/taskflow/actions/workflows/ci.yml)
[![Go](https://img.shields.io/badge/Go-1.23-00ADD8?logo=go)](https://go.dev/)
[![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16-4169E1?logo=postgresql&logoColor=white)](https://www.postgresql.org/)
[![Redis](https://img.shields.io/badge/Redis-7-DC382D?logo=redis&logoColor=white)](https://redis.io/)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)

**TaskFlow accepts background jobs over HTTP, persists their state in PostgreSQL, and distributes execution across concurrent Go workers coordinated by Redis.**

[Quick start](#quick-start) · [Architecture](#architecture) · [API](#api-reference) · [Configuration](#configuration) · [Design notes](#reliability-and-delivery-semantics)

</div>

---

## Overview

TaskFlow is a small, practical implementation of a distributed background-job system. It explores the engineering problems that appear when work must continue outside an HTTP request:

- How can multiple workers claim work without claiming the same ready item simultaneously?
- How should transient failures be retried without immediately overwhelming a dependency?
- How can a client safely retry a job-submission request after a network timeout?
- What happens when a worker exits while it owns a job?
- How can permanently failing jobs be isolated for inspection?

The project uses PostgreSQL as the durable record of job state and Redis sorted sets plus a Lua script for queue coordination. A configurable worker pool executes jobs concurrently.

> **Scope:** The included processor is intentionally a demo processor. It simulates work and controlled failures; it does not send email, charge payments, or call external services.

## Features

- **Concurrent workers:** A configurable pool of Go goroutines processes jobs independently.
- **Redis-backed scheduling:** Ready and processing jobs are tracked in Redis sorted sets.
- **Atomic claims:** A Lua script moves a ready job into the processing set and increments its delivery attempt atomically.
- **Persistent job records:** PostgreSQL stores payloads, state, attempt counts, timestamps, and the last failure.
- **Idempotent submission:** A required `Idempotency-Key` prevents duplicate job records when clients retry the same submission.
- **Exponential backoff:** Failed jobs are rescheduled with increasing delays, capped at 256 seconds.
- **Dead Letter Queue:** Jobs that reach the configured attempt limit are moved to a Redis DLQ.
- **Lease recovery:** Jobs left in the processing set past their lease deadline become eligible for another attempt.
- **Input validation:** JSON payload size, structure, task type, and query limits are validated.
- **Graceful process shutdown:** The API server supports HTTP shutdown; workers stop polling when their context is cancelled.
- **Containerized development:** Docker Compose starts PostgreSQL, Redis, the API, and the worker.
- **Continuous integration:** GitHub Actions formats, tests with the race detector, vets, and builds the Go code.

## Technology stack

| Layer | Technology | Responsibility |
|---|---|---|
| HTTP API | Go, Gin | Job submission and inspection |
| Persistence | PostgreSQL, pgx | Durable job records |
| Queue coordination | Redis, go-redis, Lua | Ready, processing, retry, and DLQ state |
| Concurrency | Go goroutines | Parallel job execution |
| Local infrastructure | Docker Compose | Reproducible development environment |
| CI | GitHub Actions | Formatting, tests, static analysis, build |

## Architecture

```mermaid
flowchart TB
    Client[HTTP client] -->|POST /api/v1/jobs| API[Gin API]
    API -->|insert job| DB[(PostgreSQL)]
    API -->|enqueue job ID| Ready[(Redis ready set)]
    Ready -->|atomic claim + lease| Workers[Concurrent Go workers]
    Workers -->|load and update state| DB
    Workers -->|acknowledge| Redis[(Redis processing / retry / DLQ)]
    Workers -->|failure + backoff| Retry[Redis delayed-ready schedule]
    Retry -->|eligible after delay| Ready
    Workers -->|attempt limit reached| DLQ[(Redis Dead Letter Queue)]
```

### Job lifecycle

```text
                    +---------+
                    | queued  |
                    +----+----+
                         |
                         v
                    +---------+
             +----->| running |-------> succeeded
             |      +----+----+
             |           |
             |           | processor returns an error
             |           v
             |      +----------+
             |      | retrying |
             |      +-----+----+
             |            |
             |      retry delay elapsed
             |            |
             +------------+
                          |
                    attempts exhausted
                          |
                          v
                        dead
```

The database stores the job's user-visible state. Redis coordinates which job IDs are eligible for workers to claim. Redis queue state and PostgreSQL state are separate systems, so the implementation includes idempotent submission and lease recovery, but it does not claim a fully transactional outbox.

## Quick start

### Requirements

- Docker Engine
- Docker Compose plugin
- Git

### Start the complete stack

```bash
git clone https://github.com/krishnagupta-007/taskflow.git
cd taskflow
docker compose up --build
```

The API becomes available at:

- Health: http://localhost:8080/health
- API base path: http://localhost:8080/api/v1

Check the service:

```bash
curl -i http://localhost:8080/health
```

Expected response when both dependencies are reachable:

```json
{
  "status": "healthy",
  "service": "taskflow-api"
}
```

Stop the stack:

```bash
docker compose down
```

Remove containers and their persisted development data:

```bash
docker compose down -v
```

**Warning:** `docker compose down -v` deletes the local PostgreSQL and Redis volumes.

## API reference

All request examples assume the API is running on `localhost:8080`.

### 1. Submit a job

`POST /api/v1/jobs`

Headers:

| Header | Required | Description |
|---|---:|---|
| `Content-Type` | Yes | `application/json` |
| `Idempotency-Key` | Yes | Client-generated key, maximum 200 characters |

Example:

```bash
curl -i -X POST http://localhost:8080/api/v1/jobs \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: welcome-email-001' \
  -d '{
    "task_type": "send_email",
    "payload": {
      "to": "developer@example.com",
      "duration_ms": 500
    }
  }'
```

A newly accepted job returns `202 Accepted` and includes its generated job ID. Repeating a request with the same idempotency key returns the existing job instead of creating another database record.

The same key should only be reused for the same logical operation. This demo stores the first request associated with a key; it does not compare later payloads for equality.

### 2. Get a job

`GET /api/v1/jobs/{id}`

```bash
curl http://localhost:8080/api/v1/jobs/JOB_UUID
```

Returns the job record, including its current state and attempt count.

### 3. List recent jobs

`GET /api/v1/jobs?limit=20`

```bash
curl 'http://localhost:8080/api/v1/jobs?limit=20'
```

The optional `limit` parameter accepts values from 1 to 100. The default is 20.

### 4. Inspect dead-lettered job IDs

`GET /api/v1/dead-letter`

```bash
curl http://localhost:8080/api/v1/dead-letter
```

Returns up to 50 job IDs currently recorded in the Redis dead-letter set. The endpoint returns IDs rather than a full DLQ management interface.

### 5. Health check

`GET /health`

Checks PostgreSQL and Redis connectivity. Returns `200 OK` when both dependencies respond, otherwise `503 Service Unavailable`.

## Try retry and DLQ behavior

The demo processor recognizes two optional payload fields:

- `fail`: when `true`, the processor deliberately returns an error.
- `duration_ms`: simulates work for 0–30,000 milliseconds.

Submit a job that always fails:

```bash
curl -i -X POST http://localhost:8080/api/v1/jobs \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: demo-failure-001' \
  -d '{
    "task_type": "demo_failure",
    "payload": {
      "fail": true
    }
  }'
```

With the default maximum of five attempts, the worker retries the job using exponential backoff and eventually marks it as dead. Inspect the job using its returned ID and inspect the DLQ endpoint.

Submit a successful simulated job:

```bash
curl -i -X POST http://localhost:8080/api/v1/jobs \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: demo-success-001' \
  -d '{
    "task_type": "generate_report",
    "payload": {
      "duration_ms": 1200
    }
  }'
```

## Configuration

The API and worker read configuration from environment variables.

| Variable | Default | Description |
|---|---|---|
| `API_ADDR` | `:8080` | HTTP listen address |
| `DATABASE_URL` | Local PostgreSQL URL | PostgreSQL connection string |
| `REDIS_ADDR` | `localhost:6379` | Redis host and port |
| `REDIS_PASSWORD` | Empty | Redis password |
| `REDIS_DB` | `0` | Redis logical database |
| `WORKER_CONCURRENCY` | `4` | Number of worker goroutines |
| `JOB_MAX_ATTEMPTS` | `5` | Maximum processing attempts |
| `JOB_LEASE_SECONDS` | `60` | How long a claimed job remains leased |

For local development without Docker Compose:

```bash
cp .env.example .env
```

Export the values from `.env` in your shell or configure them in your IDE. The application does not automatically load the `.env` file.

## Project structure

```text
taskflow/
├── cmd/
│   ├── api/              # HTTP API entry point
│   └── worker/           # Worker process entry point
├── internal/
│   ├── api/              # HTTP handlers and request validation
│   ├── config/           # Environment-based configuration
│   ├── domain/           # Job model, states, and retry policy
│   ├── queue/            # Redis scheduling and atomic claim scripts
│   ├── store/
│   │   ├── postgres.go   # PostgreSQL persistence
│   │   └── schema.sql    # Embedded PostgreSQL schema
│   └── worker/           # Worker pool and demo processor
├── .github/workflows/    # Continuous integration
├── .env.example
├── Dockerfile
├── docker-compose.yml
├── Makefile
├── go.mod
└── README.md
```

## Local development

If PostgreSQL and Redis are already running locally:

```bash
go mod tidy
go test ./...
go test -race ./...
go vet ./...
go run ./cmd/api
```

In a second terminal, start the worker:

```bash
go run ./cmd/worker
```

Useful Make targets:

| Command | Action |
|---|---|
| `make test` | Run all tests |
| `make race` | Run tests with race detector |
| `make vet` | Run `go vet` |
| `make fmt` | Format Go source files |
| `make build` | Build API and worker |
| `make up` | Build and start Docker Compose |
| `make down` | Stop Docker Compose |
| `make logs` | Follow API and worker logs |

## Reliability and delivery semantics

TaskFlow is an educational implementation of distributed job-processing patterns. Its guarantees should be understood precisely:

1. **Idempotent API submission:** The PostgreSQL unique index ensures one stored job per non-empty idempotency key. The API requires that header.
2. **Atomic Redis claim:** A Lua script atomically removes a ready ID, adds it to the processing set with a lease deadline, and increments its attempt counter.
3. **Lease-based recovery:** A later claim operation requeues IDs whose processing leases have expired. Recovery is therefore driven by worker polling.
4. **Retry scheduling:** Failed jobs are placed back into the ready sorted set with a future score. Workers only claim jobs whose score is due.
5. **Dead-lettering:** Once the maximum attempt count is reached, the ID is added to the Redis DLQ set.
6. **At-least-once execution:** A worker can perform an external side effect and crash before recording success. The job may then execute again after its lease expires. Real task handlers must be idempotent.
7. **No cross-store transaction:** PostgreSQL and Redis do not share a transaction. A production-grade system would normally add a transactional outbox/reconciliation process to close the database-to-queue consistency gap.
8. **Lease limitation:** The current worker does not heartbeat or extend a lease while a job is running. Configure the lease above the expected task duration; add lease renewal before using long-running handlers.

These limitations are intentional and documented rather than hidden behind an exactly-once claim.

## Testing and CI

The GitHub Actions workflow is intended to run on pushes to `main` and pull requests targeting `main`. It:

- Sets up the supported Go toolchain.
- Resolves and verifies module dependencies.
- Checks Go formatting.
- Runs `go test -race -cover ./...`.
- Runs `go vet ./...`.
- Builds both API and worker binaries.

A green workflow means the checks in that workflow passed for that commit. It does not, by itself, prove production readiness or provide throughput claims.

## Roadmap

- [ ] Add PostgreSQL and Redis integration tests for the complete job lifecycle.
- [ ] Add lease heartbeats and cancellation-safe worker shutdown.
- [ ] Add a transactional outbox and queue reconciliation.
- [ ] Add authenticated job submission and access control.
- [ ] Add metrics for queue depth, processing latency, retries, and failures.
- [ ] Add DLQ inspection and replay operations.
- [ ] Add reproducible load tests and publish measured results.
- [ ] Add configurable task handlers beyond the demo processor.

## Contributing

Issues and pull requests are welcome. For substantial changes, open an issue first to discuss the design. Keep changes focused, add tests for behavior changes, run formatting, tests, and `go vet` before submitting.

## License

Distributed under the MIT License. See [LICENSE](LICENSE).
