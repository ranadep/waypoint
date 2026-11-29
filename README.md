# waypoint

A durable job runtime for AI agents, built on Postgres.

Agent runs are long, call flaky APIs and cost money per step. waypoint runs each
agent as a job: if a step fails or a worker crashes, the job is retried, and
every step that already finished is replayed from its saved result instead of
being run (and paid for) again.

## Run it

Needs Go 1.25+ and Docker.

```sh
make run     # starts Postgres, then the API on :8080 with 4 workers
make test    # integration tests against the same Postgres
```

```sh
curl -XPOST localhost:8080/jobs -d '{"kind":"agent.demo","payload":{"fail_rate":0.3},"max_attempts":10}'
curl localhost:8080/jobs/1    # status, attempts, last error and saved steps
```

The `agent.demo` job runs five one-second steps that fail at random like a
rate-limited LLM API. Watch the logs: after a failure, the next attempt prints
`step replayed from checkpoint` for every step that already finished.

## How it works

| Concern | Mechanism |
|---|---|
| Concurrent claiming | `UPDATE … WHERE id = (SELECT … FOR UPDATE SKIP LOCKED LIMIT 1)`: workers never block on or double-claim a job |
| Worker crashes | A claim is a lease (`lease_until`). Workers heartbeat every lease/3. An expired lease makes the job claimable again: at-least-once delivery |
| Stale workers | The attempt number is a fencing token. Every heartbeat, completion and failure is `WHERE attempts = $n`, so a worker whose job was reclaimed gets `ErrLeaseLost` and cannot overwrite it |
| Retries | Exponential backoff, 2^attempt seconds capped at 5 minutes, ±50% jitter so a burst of failures does not retry in lockstep |
| Giving up | After `max_attempts` the job is `dead` with its last error. A sweeper also buries jobs whose worker died on the final attempt |
| Durable steps | `q.Step(ctx, job, name, fn)` stores `fn`'s output in `steps (job_id, name)`. On retry it returns the stored output without calling `fn` |
| Delayed jobs | `run_at` in the request. Without it, `run_at` is the database's `now()`, so app-server clock skew cannot make a new job briefly unclaimable |
| Idempotent enqueue | `idempotency_key` is `UNIQUE`; `INSERT … ON CONFLICT DO NOTHING` then a separate `SELECT`, which sees a concurrently committed duplicate. A retried request returns the original job id |
| Queue concurrency limits | `PUT /queues/{name} {"max_running": n}`. Claimers of a limited queue take the queue row's lock, then run the claim `UPDATE`, whose fresh snapshot counts every committed claim. Unlimited queues take no lock |
| Shutdown | SIGINT/SIGTERM stops claiming and lets in-progress jobs finish |

Code: `internal/queue` (storage and guarantees), `internal/worker` (pool,
heartbeats, panic recovery), `cmd/waypoint` (HTTP API and demo agent).

## Roadmap

- [x] Week 1: enqueue API, worker pool, leases and heartbeats, retries with backoff, crash recovery, durable steps
- [ ] Week 2: ~~delayed jobs~~, ~~idempotency keys~~, ~~per-queue concurrency limits~~, cron jobs, human-approval pauses, fan-out/fan-in
- [ ] Week 3: dashboard (queue depth, throughput, failures, step timeline, retry button), Prometheus metrics
- [ ] Week 4: chaos test (kill workers at random under load, assert zero lost jobs), throughput benchmarks, a real LLM agent as the workload
