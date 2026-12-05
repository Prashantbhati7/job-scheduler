# Distributed Job Scheduler

A distributed cron and background job system. Users define jobs with a cron expression and timezone. One elected scheduler decides when runs are due and publishes them to Kafka. A pool of workers executes them. The system is built so that a crash of any single component does not lose a run, and duplicate deliveries do not cause duplicate executions.

**Stack:** Go, TypeScript (Node.js, Express), React, PostgreSQL, Apache Kafka (KRaft), Redis, etcd, Docker Compose

**Delivery model:** at-least-once delivery with idempotent execution. Handlers should still be written to be idempotent (see [Guarantees](#guarantees-and-their-limits)).

---

## Contents

- [Architecture](#architecture)
- [How a run moves through the system](#how-a-run-moves-through-the-system)
- [Worker execution flow](#worker-execution-flow)
- [Run lifecycle](#run-lifecycle)
- [Data model](#data-model)
- [Guarantees and their limits](#guarantees-and-their-limits)
- [Failure scenarios](#failure-scenarios)
- [Design decisions](#design-decisions)
- [Benchmarks](#benchmarks)
- [Quick start](#quick-start)
- [API reference](#api-reference)
- [Dashboard](#dashboard)
- [Configuration](#configuration)
- [Testing](#testing)
- [Project structure](#project-structure)
- [Known limitations and roadmap](#known-limitations-and-roadmap)

---

## Architecture

![High-level architecture](public/highLevelArch.jpeg)

<details>
<summary>Text version of the diagram (Mermaid, renders on GitHub)</summary>

```mermaid
flowchart LR
    UI["React dashboard"] -->|REST| API["Node.js API<br/>Express + TypeScript"]
    API -->|"create, pause, resume, delete jobs<br/>read runs and logs"| PG[("PostgreSQL<br/>source of truth")]

    subgraph SCH["Scheduler replicas (Go)"]
        S1["Scheduler 1<br/>LEADER"]
        S2["Scheduler 2<br/>standby, blocked"]
    end

    S1 -->|"1. claim due jobs<br/>2. insert PENDING run, advance next_run_at"| PG
    S1 -->|"3. publish, key = job_id"| K[("Kafka topic job_runs<br/>6 partitions")]
    S1 -->|"4. mark QUEUED"| PG
    S1 <-.->|"leader lease"| E[("etcd")]
    S2 -.->|"campaign, waits for leader to fail"| E

    subgraph CG["Consumer group (Go workers)"]
        W1["Worker 1"]
        W2["Worker 2"]
        W3["Worker 3"]
    end

    K -->|"each worker polls its assigned partitions"| CG
    CG <-->|"SET NX PX run lock"| R[("Redis")]
    CG -->|"state transitions and logs"| PG
    CG -->|"retries exhausted"| DLQ[("Kafka topic<br/>job_runs.dlq")]
```

</details>

| Component | Language | Responsibility |
|---|---|---|
| API | TypeScript, Express | Create, list, pause, resume and delete jobs. Read runs and logs |
| Scheduler | Go | Leader election, find due jobs, create runs, publish to Kafka, recover stuck runs |
| Worker | Go | Consume runs, take a Redis lock, claim the run in Postgres, execute, retry, dead-letter |
| Dashboard | React, Vite | Jobs, run history, stats and execution logs |
| PostgreSQL | | System of record for jobs, runs, workers and logs |
| Kafka | | Durable buffer between scheduler and workers, partitioned by `job_id` |
| Redis | | Per-run execution lock |
| etcd | | Lease used for scheduler leader election |

The API never talks to Kafka and the scheduler never reads from Kafka. Postgres holds job definitions. Kafka carries runs, and only the scheduler publishes them.

---

## How a run moves through the system

1. **Create.** The dashboard or a client calls `POST /jobs`. The API validates the cron expression and timezone and inserts a row in `jobs` with its first `next_run_at`.
2. **Claim.** The leader scheduler's tick opens one database transaction. It selects due jobs with `FOR UPDATE SKIP LOCKED`, inserts a `PENDING` run for each, advances the job's `next_run_at`, and commits.
3. **Publish.** After the commit, the scheduler publishes each run to Kafka (key `job_id`, `acks=all`) and marks it `QUEUED` once Kafka acknowledges.
4. **Recover.** A sweeper republishes runs that stayed `PENDING` for more than a few seconds (a crash between commit and publish) and runs in `RETRYING` whose retry time has arrived.
5. **Execute.** A worker consumes the message, locks the run in Redis, claims it in Postgres, runs the handler, records the result and commits the Kafka offset. See the next section.
6. **Observe.** The dashboard reads jobs, runs and logs through the API.

Standby schedulers do nothing until the leader's etcd lease expires or the leader resigns.

---

## Worker execution flow

![Worker consume and execution flow](public/workerFlow.jpeg)

<details>
<summary>Text version of the diagram (Mermaid, renders on GitHub)</summary>

```mermaid
flowchart TD
    A["Kafka message<br/>run_id, job_id, attempt, scheduled_for"] --> B["Worker fetchMessage<br/>manual offset commit"]
    B --> C{"SET lock:run:run_id<br/>value = worker_id, EX 15s<br/>lock acquired?"}
    C -->|no| D["Another worker owns it<br/>do not execute"]
    C -->|yes| E["Postgres conditional update<br/>QUEUED to RUNNING<br/>record worker_id and attempt"]
    E --> F{"claim succeeded?"}
    F -->|no| G["Duplicate or stale message<br/>release own lock, commit offset"]
    F -->|yes| H["Execute job handler"]
    WD["Lock watchdog goroutine<br/>renew every 5s, TTL 15s<br/>Lua: renew only if owner matches"] -.-> H
    H --> I{"handler result"}
    I -->|success| J["persist SUCCEEDED"] --> J2["release Redis lock"] --> J3["commit Kafka offset"]
    I -->|retryable failure| M["persist RETRYING<br/>backoff with full jitter"] --> M2["release Redis lock"] --> M3["commit Kafka offset"]
    I -->|"permanent failure or retries exhausted"| N["persist DEAD"] --> N2["hand off to DLQ topic"] --> N3["release Redis lock"] --> N4["commit Kafka offset"]
```

</details>

Key points:

- The offset is committed only after the database state is saved, so a worker that dies mid-run causes redelivery, not loss.
- Three layers stop duplicate execution: the Redis lock, the conditional `QUEUED to RUNNING` claim (which records `worker_id` and `attempt`), and later updates that are conditional on the same fields.
- If Redis is unreachable, the worker pauses consuming instead of running jobs without locks.

---

## Run lifecycle

```mermaid
stateDiagram-v2
    [*] --> PENDING: scheduler tick commits the run
    PENDING --> QUEUED: Kafka acknowledged the publish
    QUEUED --> RUNNING: worker claims it
    RUNNING --> SUCCEEDED: handler succeeded
    RUNNING --> RETRYING: retryable failure
    RETRYING --> QUEUED: sweeper republishes after next_retry_at
    RUNNING --> DEAD: retries exhausted or permanent failure
    SUCCEEDED --> [*]
    DEAD --> [*]
```

| Status | Meaning |
|---|---|
| `PENDING` | Saved in Postgres, not yet confirmed in Kafka |
| `QUEUED` | In Kafka, waiting for a worker |
| `RUNNING` | Claimed by a worker (`worker_id` and `attempt` recorded) |
| `SUCCEEDED` | Finished successfully |
| `RETRYING` | Failed, waiting for `next_retry_at` |
| `DEAD` | Gave up. Also published to `job_runs.dlq` |
| `CANCELLED` | Reserved in the schema for manual cancellation |

A job gets the first attempt plus up to `max_retries` retries.

---

## Data model

Migrations are in `migrations/` and run with `golang-migrate`. All timestamps are `timestamptz` (UTC).

**`jobs`**: `id`, `name`, `cron_expr`, `timezone`, `payload` (JSONB), `priority`, `max_retries`, `timeout_seconds`, `enabled`, `next_run_at`, `created_at`, `updated_at`, `deleted_at` (soft delete).
Added in migration 2: `handler`, `misfire_policy`, `overlap_policy`, `max_concurrency`, `consecutive_failures`, `owner_id`.

**`job_runs`**: `id` (also the idempotency key), `job_id`, `scheduled_for`, `status`, `attempt`, `worker_id`, `next_retry_at`, `queued_at`, `started_at`, `finished_at`, `error`, `created_at`.
Added in migration 2: `trigger_type`, `cancelled_at`.

- `UNIQUE (job_id, scheduled_for)` is the final guard against double scheduling.
- A partial index on `status IN (PENDING, QUEUED, RUNNING, RETRYING)` keeps the sweeper and dashboard queries fast as history grows.

**`workers`**: `id`, `host`, `status`, `started_at`, `last_heartbeat`.

**`run_logs`**: `id`, `run_id`, `attempt`, `ts`, `level`, `message`.

**Outside Postgres**

| System | Key or topic | Purpose |
|---|---|---|
| Redis | `lock:run:{run_id}` = `worker_id`, TTL 15s | Per-run execution lock, renewed every 5s |
| etcd | election key under a lease | Scheduler leader election |
| Kafka | `job_runs` (6 partitions, key `job_id`) | Runs to execute |
| Kafka | `job_runs.dlq` (1 partition) | Runs that exhausted retries |

---

## Guarantees and their limits

| Guarantee | How it is achieved |
|---|---|
| A due tick is never lost | Run row and `next_run_at` change in one transaction. The sweeper republishes runs saved but never published |
| A tick is scheduled at most once | `UNIQUE (job_id, scheduled_for)` with `ON CONFLICT DO NOTHING`, plus a single elected leader |
| A run is not executed twice concurrently | Redis `SET NX PX` lock, conditional claim in Postgres, fenced updates |
| A crashed worker does not lose a run | Offset committed only after the DB write, so the message is redelivered |
| Per-job ordering | Kafka key is `job_id`, so all runs of a job go to one partition |
| Retries do not stampede | Full-jitter exponential backoff |

Limits to be aware of:

- **This is at-least-once, not exactly-once.** If a worker finishes the side effect and dies before saving the result, the run can execute again. Handlers should be idempotent. Use `run_id` as an idempotency key when calling external systems.
- **A paused or very slow worker can lose its lock.** The fenced database updates stop it from overwriting newer results, but its side effect may already have happened.
- **Leader failover has a gap.** After a hard crash, ticks wait until the lease expires. Missed ticks are handled by the misfire behaviour of the scheduler, not replayed one by one.
- **One slow job delays the messages behind it on the same partition.**

---

## Failure scenarios

| Failure | What happens |
|---|---|
| Leader scheduler is killed | Lease expires, standby wins the election and continues. Unique constraint prevents duplicates if leadership briefly overlaps |
| Scheduler crashes between commit and publish | Run stays `PENDING`. The sweeper republishes it |
| Kafka publish fails | Run stays `PENDING` and is retried by the sweeper |
| Worker dies mid-run | Offset not committed, so Kafka redelivers. The lock expires after its TTL |
| Duplicate message delivered | Lock or conditional claim fails, the duplicate is dropped and the offset committed |
| Handler fails | Run goes to `RETRYING` with backoff, then back to the queue. After the last retry it becomes `DEAD` and goes to the DLQ |
| Redis unavailable | Workers pause consuming rather than run without locks |
| Database write fails after the handler | Offset is not committed, so the message is redelivered |

---

## Design decisions

**Why Kafka between scheduler and workers?** Kafka decouples deciding when to run from running. A burst of due jobs or a worker outage just builds up in the topic. Partitions give parallelism, and consumer groups handle rebalancing when a worker dies. Kafka does not schedule anything on its own, so the scheduler still decides when each run is due.

**Why Postgres as the source of truth?** Job definitions and run state need transactions and queries. The unique constraint on `(job_id, scheduled_for)` gives a durable duplicate guard that survives any Kafka or Redis failure.

**Why create the run before publishing (outbox pattern)?** If the scheduler published first and crashed before saving, the run would exist only in Kafka. Saving a `PENDING` run in the same transaction as `next_run_at`, then publishing, means a crash always leaves something the sweeper can find.

**Why do retries wait in Postgres instead of a Kafka retry topic?** Kafka cannot delay a message. Storing `next_retry_at` and letting the sweeper republish keeps retry timing exact and visible in the database.

**Why commit the offset after the DB write?** It trades possible duplicates for no lost runs, which is the right trade for a scheduler. The lock and fenced updates then handle duplicates.

**Why key messages by `job_id`?** All runs of one job land on one partition in order. The cost is that one very busy job can create a hot partition.

**Why full-jitter backoff?** Plain exponential backoff makes many failed jobs retry at the same instants. Picking a random delay between zero and the exponential cap spreads the load.

**Why a lock watchdog?** A fixed TTL is either too short for long jobs or too slow to release after a crash. A short TTL renewed every few seconds by a goroutine, using a Lua script that renews only if the caller still owns the lock, gives fast recovery and safe long runs.

**Why etcd for leader election?** Lease-based election gives one active scheduler without writing a consensus protocol. A graceful stop resigns immediately. A crash is bounded by the lease TTL.

---

## Benchmarks

Measured on a local development machine with the Docker Compose stack. These are component-level numbers, not production throughput.

| Measurement | Result |
|---|---|
| Leader failover, graceful stop (resign) | about 90 ms |
| Leader failover, hard kill (SIGKILL) | about 3.4 s, bounded by the lease TTL |
| Redis lock acquire and release | about 308 µs per cycle |
| Redis lock renewal | about 152 µs per renewal |
| Cron expression evaluation | about 475 ns per call |
| Timezone-aware next-run calculation | about 22 µs per call |

Reproduce the Go benchmarks (the Redis ones need the compose stack running):

```bash
cd go-scheduler
go test -bench=. -benchmem -run '^$' ./internal/redis ./internal/cronutil
```

---

## Quick start

### Prerequisites

- Docker and Docker Compose
- Go (version in `go-scheduler/go.mod`)
- Node.js 20+ and npm

### 1. Start the infrastructure

```bash
git clone https://github.com/Prashantbhati7/job-scheduler.git
cd job-scheduler

cp .env.example .env
make up
make migrate-up
```

`make up` starts Postgres, Redis, etcd, Kafka (KRaft), a one-shot job that creates the topics, and Kafka UI. Check with `docker compose ps`.

| Service | Address |
|---|---|
| PostgreSQL | `localhost:5432` |
| Redis | `localhost:6379` |
| Kafka | `localhost:9092` |
| etcd | `localhost:2379` |
| Kafka UI | http://localhost:8080 |

### 2. Run the services

Use a separate terminal for each.

```bash
make api-dev          # API on http://localhost:3000
make scheduler-test   # scheduler (leader election, tick loop, sweeper)
make worker-test      # worker (Kafka consumer)
make dashboard-dev    # dashboard (Vite dev server)
```

To try failover, start a second scheduler in another terminal, then stop the first one and watch the second take over.

### 3. Create a job

```bash
curl -X POST http://localhost:3000/jobs \
  -H "Content-Type: application/json" \
  -d '{
    "name": "data-warehouse-sync",
    "cron_expr": "*/2 * * * *",
    "timezone": "UTC",
    "payload": { "table": "orders", "batch_size": 500 },
    "max_retries": 3,
    "timeout_seconds": 30
  }'
```

Within two minutes the job appears as a run in the dashboard and moves through `QUEUED`, `RUNNING` and `SUCCEEDED`.

### Useful commands

```bash
make psql         # open a psql shell
make topics       # list Kafka topics
make logs         # follow container logs
make reset        # stop everything and delete volumes
make migrate-down # roll back the last migration
```

---

## API reference

Base URL: `http://localhost:3000`

| Method | Path | Purpose |
|---|---|---|
| POST | `/jobs` | Create a job |
| GET | `/jobs` | List jobs |
| GET | `/jobs/:id` | Get one job |
| GET | `/jobs/:id/runs` | Run history for one job |
| PATCH | `/jobs/:id/pause` | Pause a job |
| PATCH | `/jobs/:id/resume` | Resume a job (recomputes `next_run_at` from now) |
| DELETE | `/jobs/:id` | Soft delete a job |
| GET | `/runs` | List runs |
| GET | `/runs/:id` | Get one run |
| GET | `/runs/:id/logs` | Execution logs of a run |
| GET | `/health` | Liveness and database check |

Example create response (`201 Created`):

```json
{
  "id": "e8df5e8c-843b-4ce3-a226-5be9ff3b26cb",
  "name": "data-warehouse-sync",
  "cron_expr": "*/2 * * * *",
  "timezone": "UTC",
  "payload": { "table": "orders", "batch_size": 500 },
  "max_retries": 3,
  "timeout_seconds": 30,
  "enabled": true,
  "next_run_at": "2026-10-28T02:00:00.000Z",
  "created_at": "2026-10-28T01:58:12.431Z",
  "updated_at": "2026-10-28T01:58:12.431Z",
  "deleted_at": null
}
```

---

## Dashboard

A React 18 and Vite single-page app in `dashboard/`.

- Jobs table with status, next run time and pause, resume and delete actions
- Create-job modal
- Run history table with status, attempt, worker and timing
- Stats bar with counts by status
- Log viewer for the execution logs of a run
- Refreshes by polling the API on an interval

```bash
make dashboard-dev      # development
make dashboard-build    # production build
```

---

## Configuration

Copy `.env.example` to `.env`. All services read the same variables.

| Variable | Default | Purpose |
|---|---|---|
| `POSTGRES_HOST`, `POSTGRES_PORT` | `localhost`, `5432` | Database address |
| `POSTGRES_USER`, `POSTGRES_PASSWORD`, `POSTGRES_DB` | `scheduler`, `change_me`, `scheduler` | Database credentials. Change the password |
| `POSTGRES_SSLMODE` | `disable` | SSL mode |
| `REDIS_ADDR`, `REDIS_PASSWORD`, `REDIS_DB` | `localhost:6379`, empty, `0` | Redis connection |
| `KAFKA_BROKERS` | `localhost:9092` | Broker list |
| `KAFKA_TOPIC_RUNS`, `KAFKA_TOPIC_DLQ` | `job_runs`, `job_runs.dlq` | Topic names |
| `ETCD_ENDPOINTS` | `localhost:2379` | etcd endpoints |
| `API_PORT` | `3000` | API port |
| `LOG_LEVEL` | `info` | Log verbosity |

Never commit `.env`. It is listed in `.gitignore`.

---

## Testing

```bash
make test             # Go and API tests

cd go-scheduler && go test -v -count=1 ./...
cd api && npm test
```

Go tests cover cron parsing and timezone handling, configuration, the Redis lock (acquire, owner-only release, renewal), leader election, and the worker consumer paths using a mocked query layer. The Go packages also include benchmarks for cron evaluation and Redis locking.

Manual checks worth running:

1. **Duplicate guard.** Insert two runs with the same `(job_id, scheduled_for)`. The second fails with a unique violation.
2. **Leader failover.** Run two schedulers, kill the leader, and confirm the standby takes over and each tick still produces exactly one run.
3. **Worker crash.** Kill a worker mid-run and confirm the message is redelivered and the run finishes.
4. **Retry path.** Make a handler fail and watch the run go `RETRYING`, back to `QUEUED`, and finally `DEAD` in the DLQ.

---

## Project structure

```
.
├── api/                      # Control plane (TypeScript, Express)
│   └── src/
│       ├── controllers/      # job, run and health controllers
│       ├── routes/           # /jobs, /runs, /health
│       ├── services/         # job and run logic, cron validation
│       ├── app.ts, config.ts, db.ts, index.ts
├── dashboard/                # React 18 + Vite UI
│   └── src/components/       # JobsTable, RunsTable, StatsBar, CreateJobModal, LogViewerModal
├── go-scheduler/             # Execution plane (Go)
│   ├── cmd/
│   │   ├── scheduler/        # scheduler entry point
│   │   └── worker/           # worker entry point
│   ├── db/                   # sqlc generated code and raw SQL in db/query
│   └── internal/
│       ├── config/           # environment loading
│       ├── cronutil/         # cron parsing and next-run calculation
│       ├── election/         # etcd leader election
│       ├── kafka/            # producer, consumer and message schema
│       ├── redis/            # lock helpers (acquire, renew, release)
│       ├── retry/            # full-jitter backoff
│       ├── scheduler/        # tick loop and sweeper
│       └── worker/           # consumer loop, handler, DLQ hand-off
├── migrations/               # versioned SQL migrations
├── public/                   # README images
├── scripts/                  # create-topics.sh
├── docker-compose.yml        # Postgres, Redis, etcd, Kafka, Kafka UI
├── Makefile
└── .env.example
```

---

## Known limitations and roadmap

Current limitations:

- The worker ships with a placeholder handler that simulates work. A handler registry (selected by the job's `handler` field) is the next step.
- The schema reserves `misfire_policy`, `overlap_policy`, `max_concurrency` and `owner_id`. Choosing these per job is not exposed through the API yet.
- Workers do not yet send heartbeats and no reaper requeues runs held by a dead worker. Recovery today relies on Kafka redelivery and lock expiry.
- Workers process one message at a time. A long job delays the messages behind it on its partition.
- No authentication on the API.
- Retries wait in Postgres, so retry timing is accurate to the sweeper interval, not to the millisecond.

Roadmap:

- Handler registry with `http_webhook`, `sleep` and `flaky` handlers
- Worker heartbeats and a reaper for dead workers
- Manual trigger, retry of dead runs, and cancellation endpoints
- Prometheus metrics and a Grafana dashboard (consumer lag, run latency, leader changes)
- Per-job misfire and overlap policies
- Concurrency inside a worker with ordered offset commits
- API authentication and per-owner jobs
- Dockerfiles for the scheduler, worker and API, and CI