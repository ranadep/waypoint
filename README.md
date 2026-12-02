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

# pause for a human after step 2, then approve
curl -XPOST localhost:8080/jobs -d '{"kind":"agent.demo","payload":{"approval":true}}'
curl -XPOST localhost:8080/jobs/2/signals/approve -d '{"approved":true}'

# fan out 3 sub-agents and resume when all finish
curl -XPOST localhost:8080/jobs -d '{"kind":"agent.demo","payload":{"fan_out":3}}'

# run every 5 minutes (UTC); "cron": "" deletes it
curl -XPUT localhost:8080/schedules/digest -d '{"cron":"*/5 * * * *","job":{"kind":"agent.demo"}}'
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
| Retries | Exponential backoff, 2^failures seconds capped at 5 minutes, ±50% jitter so a burst of failures does not retry in lockstep |
| Giving up | After `max_attempts` the job is `dead` with its last error. A sweeper also buries jobs whose worker died on the final attempt |
| Durable steps | `q.Step(ctx, job, name, fn)` stores `fn`'s output in `steps (job_id, name)`. On retry it returns the stored output without calling `fn` |
| Delayed jobs | `run_at` in the request. Without it, `run_at` is the database's `now()`, so app-server clock skew cannot make a new job briefly unclaimable |
| Idempotent enqueue | `idempotency_key` is `UNIQUE`; `INSERT … ON CONFLICT DO NOTHING` then a separate `SELECT`, which sees a concurrently committed duplicate. A retried request returns the original job id |
| Queue concurrency limits | `PUT /queues/{name} {"max_running": n}`. Claimers of a limited queue take the queue row's lock, then run the claim `UPDATE`, whose fresh snapshot counts every committed claim. Unlimited queues take no lock |
| Cron | Hand-written 5-field parser (UTC). Every instance's sweeper locks due `schedules` rows with `SKIP LOCKED`, enqueues and advances `next_run_at` in one transaction: a run is never skipped or doubled, and runs missed during an outage fire once, not once per miss |
| Pauses (human approval) | `q.WaitSignal(ctx, job, "approve")` returns the signal's payload, or parks the job as `waiting` and returns `ErrPaused`. A parked job holds no worker. `POST /jobs/{id}/signals/{name}` saves the payload as a step and wakes the job, which replays its finished steps and continues |
| Fan-out / fan-in | `q.FanOut(ctx, job, name, children)` enqueues children with `parent_id` and keys derived from the parent, so re-runs never duplicate them, then parks the parent until every child has succeeded or died |
| No lost wakeups | Both sides write, then wake in a new statement: the waiter parks then re-checks itself; the signaller or last child commits then wakes the waiter. Statement snapshots guarantee at least one wake sees both writes. A crash between write and wake is caught by the sweeper's `WakeReady` |
| Pauses vs retries | Parking raises `max_attempts` by one instead of lowering `attempts`, so a pause costs no retry and the fencing token only ever grows. Backoff grows with a separate `failures` count, so pauses do not lengthen retry delays |
| Shutdown | SIGINT/SIGTERM stops claiming and lets in-progress jobs finish |

Code: `internal/queue` (storage and guarantees), `internal/worker` (pool,
heartbeats, panic recovery), `cmd/waypoint` (HTTP API and demo agent).

## Roadmap

- [x] Week 1: enqueue API, worker pool, leases and heartbeats, retries with backoff, crash recovery, durable steps
- [x] Week 2: delayed jobs, idempotency keys, per-queue concurrency limits, cron jobs, human-approval pauses, fan-out/fan-in
- [ ] Week 3: dashboard (queue depth, throughput, failures, step timeline, retry button) is done: landing page at `/`, dashboard at `/app`, backed by `GET /stats`, `GET /jobs` and `POST /jobs/{id}/retry`. Prometheus metrics remain
- [ ] Week 4: chaos test (kill workers at random under load, assert zero lost jobs), throughput benchmarks, a real LLM agent as the workload
