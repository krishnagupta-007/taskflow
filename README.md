# TaskFlow

**A distributed job processing system built with Go, Redis, and PostgreSQL.**

TaskFlow demonstrates reliable background processing with concurrent workers, delayed retries, idempotent job submission, and a Dead Letter Queue (DLQ).

## Architecture

```text
                  POST /api/v1/jobs
                         |
                         v
                  +-------------+
                  |  Gin API    |
                  +------+------+
                         | persist
                         v
                  +-------------+       +----------------+
                  | PostgreSQL  |       | Redis ZSETs    |
                  | job records |       | ready/working  |
                  +-------------+       | delayed / DLQ  |
                                        +-------+--------+
                                                |
                                      atomic claim + lease
                                                |
                              +-----------------+-----------------+
                              |                 |                 |
                         +----v----+       +----v----+        +---v-----+
                         | Worker 1|       | Worker 2|  ...   | Worker N|
                         +---------+       +---------+        +---------+
```

PostgreSQL is the source of truth for job records. Redis coordinates ready jobs, active leases, retry scheduling, and dead-lettered IDs. Workers claim jobs atomically with a Lua script so two workers cannot claim the same ready item at the same instant. Expired leases are returned to the ready queue on the next claim attempt.

## Features

- Concurrent worker pool using Go goroutines.
- Redis-backed scheduling with atomic Lua-based claims.
- PostgreSQL persistence for job state and payloads.
- Required idempotency key on submissions, allowing safe client retries and recovery of pending queue writes.
- Exponential retry delays (2, 4, 8... seconds, capped at 256 seconds).
- Dead Letter Queue after the configured maximum attempts.
- Lease-based recovery for jobs abandoned by a crashed worker.
- Graceful API and worker shutdown.
- Docker Compose development environment and GitHub Actions CI.

## Quick start

Requirements: Docker Engine with the Compose plugin.

```bash
git clone https://github.com/krishnagupta-007/taskflow.git
cd taskflow
docker compose up --build
```

The API listens on [http://localhost:8080](http://localhost:8080).

## API

### Health

```bash
curl http://localhost:8080/health
```

### Submit a job

```bash
curl -i http://localhost:8080/api/v1/jobs \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: welcome-email-001' \
  -d '{"task_type":"send_email","payload":{"to":"dev@example.com","duration_ms":500}}'
```

A new job returns `202 Accepted`. Repeating the same request with the same idempotency key returns the original job rather than creating a duplicate.

### Simulate a failed job

The demo processor supports a `fail` field so retry and DLQ behavior can be observed:

```bash
curl http://localhost:8080/api/v1/jobs \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: demo-failure-001' \
  -d '{"task_type":"demo_failure","payload":{"fail":true}}'
```

With the default five attempts, the job is eventually moved to the DLQ.

### Get a job

```bash
curl http://localhost:8080/api/v1/jobs/JOB_UUID
```

### List recent jobs

```bash
curl 'http://localhost:8080/api/v1/jobs?limit=20'
```

### Inspect the Dead Letter Queue

```bash
curl http://localhost:8080/api/v1/dead-letter
```

## Configuration

| Variable | Default | Description |
|---|---|---|
| `API_ADDR` | `:8080` | API listen address |
| `DATABASE_URL` | local PostgreSQL URL | PostgreSQL connection string |
| `REDIS_ADDR` | `localhost:6379` | Redis address |
| `REDIS_PASSWORD` | empty | Redis password |
| `REDIS_DB` | `0` | Redis logical database |
| `WORKER_CONCURRENCY` | `4` | Number of concurrent workers |
| `JOB_MAX_ATTEMPTS` | `5` | Attempts before dead-lettering |
| `JOB_LEASE_SECONDS` | `60` | Worker claim lease duration |

## Development

```bash
cp .env.example .env
go mod tidy
go test -race ./...
go vet ./...
go run ./cmd/api
```

Run workers in a second terminal with `go run ./cmd/worker`. PostgreSQL and Redis must be available locally.

## Important implementation notes

- The included `DemoProcessor` is an example task handler, not an email or payment integration. Replace it with application-specific processors.
- A lease is a crash-recovery mechanism, not a guarantee of exactly-once execution. A worker can finish work and crash before acknowledging it; therefore task handlers should be idempotent.
- For production, add lease heartbeats for long-running tasks, authentication/authorization, metrics, structured tracing, retention policies, and integration/load tests against real PostgreSQL and Redis.
- Queue state is stored in Redis. Use Redis persistence and backups appropriate to your deployment requirements.

## License

MIT
