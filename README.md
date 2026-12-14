# taskq

A persistent **background job queue** service in Go, using only the standard library. Producers enqueue jobs over HTTP; workers long-poll for them, process them and acknowledge them. Failed jobs are **retried with exponential backoff**, jobs that keep failing go to a **dead-letter queue**, and every change is recorded in a **write-ahead log**, so nothing is lost if the server crashes.

It works like a small, self-hosted version of Amazon SQS, Sidekiq or Celery's broker.

```
producer ──POST /queues/emails/jobs──►  ┌──────────── taskq ─────────────┐
                                        │ ready (priority heap)          │
worker ◄──POST /queues/emails/lease──── │ delayed (time heap)            │ ──► WAL (append-only)
worker ──POST /jobs/{id}/ack|fail────►  │ leased (lease-deadline heap)   │
                                        │ dead letters                   │
                                        └────────────────────────────────┘
```

## Features

- **Priorities**: higher-priority jobs are handed out first, and jobs of equal priority stay in FIFO order
- **Delayed jobs**: schedule a job to start later with `delay_ms`
- **Visibility timeouts (leases)**: a leased job is invisible to other workers. If its worker crashes, the lease expires and the job is retried automatically.
- **Lease tokens**: each attempt number acts as a token, so a slow worker whose lease already expired *cannot* acknowledge a job that has since been handed to another worker
- **Heartbeats**: `extend` keeps a lease alive for long-running jobs, and the Go worker runtime does this automatically
- **Retries with exponential backoff** (1s, 2s, 4s…, capped), and a **dead-letter queue** after `max_attempts`, with **redrive** to send dead jobs back
- **Long polling**: workers wait up to 30s and are woken the instant a job arrives, so there is no busy polling
- **Durability**: the append-only WAL is replayed on startup. Jobs that were in flight become available again, a torn final record from a crash is ignored, and the log is **compacted** in the background.
- **Go client and worker runtime**: concurrency, heartbeats, **panic recovery** (a panicking handler fails its job instead of killing the worker), and graceful shutdown
- **Operations**: per-queue stats (`/stats`), health check, graceful shutdown, and a distroless Docker image

## Quick start

```bash
go run ./cmd/taskq                 # server on :7070, WAL in ./taskq.wal
go run ./cmd/worker                # demo worker: seeds 5 jobs and fails 30% of attempts
curl -s localhost:7070/stats
```

```
✗ job 3f9a1c2e attempt 1/3: SMTP timeout for userc@example.com
✓ job 8b04d7aa sent "Welcome!" to usera@example.com (priority 0)
✓ job 3f9a1c2e sent "Welcome!" to userc@example.com (priority 2)
[{"queue":"emails","ready":0,"delayed":0,"leased":0,"dead":0,"enqueued_total":6,"acked_total":6,"failed_total":7}]
```

## HTTP API

| Method | Path | Body / query | Response |
|---|---|---|---|
| `POST` | `/queues/{q}/jobs` | `{payload, priority?, delay_ms?, max_attempts?}` | `201` job |
| `POST` | `/queues/{q}/lease` | `?visibility=30s&wait=10s` | `200` job, or `204` if none |
| `POST` | `/jobs/{id}/ack` | `{attempt}` | `204`, `404`, or `409` for a stale lease |
| `POST` | `/jobs/{id}/fail` | `{attempt, error}` | `200` job (pending with backoff, or dead) |
| `POST` | `/jobs/{id}/extend` | `{attempt, visibility_ms}` | `200` job |
| `GET` | `/jobs/{id}` | | job |
| `GET` | `/queues/{q}/dead` | | dead-lettered jobs |
| `POST` | `/queues/{q}/redrive` | | `{redriven: n}` |
| `GET` | `/stats`, `/healthz` | | |

## Writing a worker in Go

```go
c := client.New("http://localhost:7070")
c.Enqueue(ctx, "emails", Email{To: "a@b.c"}, client.EnqueueOptions{Priority: 1, MaxAttempts: 5})

c.Run(ctx, "emails", client.WorkerOptions{Concurrency: 8}, func(ctx context.Context, j client.Job) error {
    var e Email
    json.Unmarshal(j.Payload, &e)
    return send(e) // return an error (or panic) to retry with backoff
})
```

## Design notes

- **Three heaps** keep every operation O(log n): ready jobs ordered by (priority, sequence), delayed jobs by `RunAt`, and leased jobs by `LeaseUntil`. A periodic `Tick` moves due delayed jobs to ready and reclaims expired leases, and `Lease` ticks first so results never depend on timer jitter.
- **The WAL stores state, not operations**: each record is either the job's full current state (`put`) or a deletion (`del`). Replay keeps the last record per job, which makes compaction a simple rewrite of live jobs (temp file, `fsync`, `rename`).
- **This is at-least-once delivery**: a job can run more than once (for example, if a worker finishes but crashes before acking), so handlers should be idempotent. This is the same contract SQS and Sidekiq offer.

## Tests

```bash
go test -race -cover ./...
```

- **Broker** (fake clock, deterministic): priority and FIFO ordering, delays, ack, exact backoff timing, dead-lettering and redrive, lease expiry with **stale-token rejection**, heartbeats, stats, **WAL crash recovery including a torn final record**, compaction, and 16 concurrent workers processing 2,000 jobs **exactly once** under the race detector
- **HTTP plus client**: full round trips, long-poll wake-up latency, input validation, and an end-to-end worker run where flaky jobs are retried and a panicking "poison" message lands in the dead-letter queue

## License

MIT
