# waypoint

Durable job runtime for AI agents on Postgres. A portfolio and interview piece
aimed at SDE (backend/infra) roles: the engineering lives in the engine, and the
AI agent is only the demo workload. Do not let it turn into an LLM app.

The README has the design table and the four-week roadmap. Weeks 1 to 4 and the
Prometheus metrics are done.

## Commands

```sh
make run     # Postgres via docker compose, then API on :8080 with 4 workers
make test    # go test -race -p 1 ./... against that Postgres (tests skip without DATABASE_URL)
```

If Go is not installed locally (`go version` fails), build and test in a container:

```sh
docker compose up -d --wait postgres
docker run --rm --network waypoint_default \
  -e DATABASE_URL=postgres://waypoint:waypoint@postgres:5432/waypoint \
  -v "$PWD":/src -v waypoint-gomod:/go/pkg/mod -w /src golang:1.25 go test -race -p 1 ./...
```

Docker Desktop may need starting first (`open -a Docker`).

## Layout

- `internal/queue`: all SQL and every delivery guarantee. Changes to semantics go here.
- `internal/worker`: pool, heartbeats, panic recovery, graceful shutdown. No SQL.
- `internal/db`: pool and `schema.sql` (embedded, idempotent `IF NOT EXISTS`, no migration tool yet).
- `cmd/waypoint`: HTTP API and the `agent.demo` handler.

## Invariants (do not break)

- Delivery is at-least-once. Handlers and steps may run more than once; never claim exactly-once.
- `attempts` is the fencing token. Every write a worker makes to a claimed job must include
  `WHERE id = $1 AND attempts = $2 AND status = 'running'` (use `Queue.fenced`) and treat
  zero rows as `ErrLeaseLost`.
- Claiming uses `FOR UPDATE SKIP LOCKED` in a single `UPDATE … WHERE id = (SELECT …)`. Keep the claim one statement.
  For a queue with a limit, the same transaction first locks its `queues` row; the claim must stay a separate,
  later statement so its snapshot sees claims committed while it waited.
- Schema changes: edit `schema.sql`, then `docker compose down -v` to recreate the dev database (no migrations yet).
- `Step` results are immutable once saved: first write wins (`ON CONFLICT DO NOTHING`), every caller gets the stored output.
- Jobs on their final attempt with an expired lease are never re-claimed; `BuryExpired` moves them to `dead`.
- Waiting jobs: anything that can make a waiting job ready must commit its write and *then* call `wake` in a
  new statement, and `park` must wake itself after parking. All readiness goes through the one `ready`
  predicate in `wait.go`. Never put a wake in the same statement or snapshot as the write it depends on.
- Parking never lowers `attempts` (fencing token); it raises `max_attempts` so a pause costs no retry.
- Race tests: warm the pool first (`warm(q)`), or claims run one at a time and the race never happens.
  Prove a race test works by breaking the code it guards and watching it fail; if chance can't hit the
  window, force the interleaving deterministically (see `wait_internal_test.go`).

## Conventions

- Standard library first (`net/http` 1.22 routing, `log/slog`). The only dependency is pgx; ask before adding another.
- Every new guarantee gets an integration test in `internal/queue/queue_test.go` against real Postgres, no mocks.
- Comments explain why, not what. Keep the README design table in sync when behaviour changes; it is the interview script.
