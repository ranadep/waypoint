// Package queue is a Postgres-backed job queue with leases, retries and
// durable steps. Delivery is at-least-once: a job whose worker dies is
// claimed again once its lease expires.
package queue

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"math/rand/v2"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// ErrLeaseLost means another worker now owns the job (our lease expired and
// it was reclaimed). The caller must stop working on it.
var ErrLeaseLost = errors.New("queue: lease lost")

type Queue struct {
	pool                    *pgxpool.Pool
	stepsRan, stepsReplayed atomic.Int64
}

// StepCounts reports, for this process, how many Step calls ran their function
// and how many were answered from a saved result.
func (q *Queue) StepCounts() (ran, replayed int64) {
	return q.stepsRan.Load(), q.stepsReplayed.Load()
}

func New(pool *pgxpool.Pool) *Queue { return &Queue{pool: pool} }

type NewJob struct {
	Queue       string          `json:"queue"`
	Kind        string          `json:"kind"`
	Payload     json.RawMessage `json:"payload"`
	Priority    int             `json:"priority"`
	MaxAttempts int             `json:"max_attempts"`
	RunAt       *time.Time      `json:"run_at"`
	// IdempotencyKey makes retried enqueues safe: a second Enqueue with the
	// same key returns the first job's id and creates nothing.
	IdempotencyKey string `json:"idempotency_key"`
	// ParentID is set by FanOut only; the API cannot set it.
	ParentID int64 `json:"-"`
}

// Job is a claimed job. Attempt doubles as a fencing token: every write a
// worker makes is conditioned on it, so a stale worker cannot touch a job
// that was reclaimed by someone else.
type Job struct {
	ID          int64           `json:"id"`
	Queue       string          `json:"queue"`
	Kind        string          `json:"kind"`
	Payload     json.RawMessage `json:"payload"`
	Attempt     int             `json:"attempt"`
	MaxAttempts int             `json:"max_attempts"`
	Failures    int             `json:"failures"`
	ParentID    int64           `json:"parent_id,omitempty"`
}

func (q *Queue) Enqueue(ctx context.Context, j NewJob) (int64, error) {
	return enqueue(ctx, q.pool, j)
}

// querier is a pool or a transaction.
type querier interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

func enqueue(ctx context.Context, db querier, j NewJob) (int64, error) {
	if j.Queue == "" {
		j.Queue = "default"
	}
	if j.MaxAttempts <= 0 {
		j.MaxAttempts = 5
	}
	if len(j.Payload) == 0 {
		j.Payload = json.RawMessage("{}")
	}
	// Default run_at to the database clock: Claim compares against now(), and a
	// client clock running ahead would make a fresh job briefly not due.
	var id int64
	err := db.QueryRow(ctx, `
		INSERT INTO jobs (queue, kind, payload, priority, max_attempts, run_at, idempotency_key, parent_id)
		VALUES ($1, $2, $3, $4, $5, COALESCE($6::timestamptz, now()), NULLIF($7, ''), NULLIF($8, 0))
		ON CONFLICT (idempotency_key) DO NOTHING RETURNING id`,
		j.Queue, j.Kind, j.Payload, j.Priority, j.MaxAttempts, j.RunAt, j.IdempotencyKey, j.ParentID).Scan(&id)
	if errors.Is(err, pgx.ErrNoRows) {
		// The key exists. ON CONFLICT waited for that insert to commit, so this
		// new statement sees it. (A CTE in the same statement would not.)
		err = db.QueryRow(ctx,
			`SELECT id FROM jobs WHERE idempotency_key = $1`, j.IdempotencyKey).Scan(&id)
	}
	return id, err
}

// SetLimit caps how many jobs of a queue may run at once across all workers.
// max <= 0 removes the cap.
func (q *Queue) SetLimit(ctx context.Context, queue string, max int) error {
	if max <= 0 {
		_, err := q.pool.Exec(ctx, `DELETE FROM queues WHERE name = $1`, queue)
		return err
	}
	_, err := q.pool.Exec(ctx, `
		INSERT INTO queues (name, max_running) VALUES ($1, $2)
		ON CONFLICT (name) DO UPDATE SET max_running = EXCLUDED.max_running`, queue, max)
	return err
}

// Claim takes the next ready job on a queue and leases it. A job is ready when
// it is queued and due, or running with an expired lease (its worker died).
// SKIP LOCKED lets many workers claim concurrently without blocking each other.
// Returns nil, nil when nothing is ready, or when the queue is at its limit.
//
// A queue with a limit (SetLimit) serialises its claimers on the queue's row
// lock. The claim UPDATE runs after the lock is taken, so in READ COMMITTED it
// gets a fresh snapshot that counts every claim committed before ours.
func (q *Queue) Claim(ctx context.Context, queue string, lease time.Duration) (*Job, error) {
	tx, err := q.pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)

	var limit *int // nil: no limit, and no lock taken
	err = tx.QueryRow(ctx, `SELECT max_running FROM queues WHERE name = $1 FOR UPDATE`, queue).Scan(&limit)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return nil, err
	}

	var j Job
	err = tx.QueryRow(ctx, `
		UPDATE jobs SET status = 'running', attempts = attempts + 1,
		       lease_until = now() + make_interval(secs => $2), updated_at = now()
		WHERE id = (
		    SELECT id FROM jobs
		    WHERE queue = $1 AND attempts < max_attempts
		      AND ((status = 'queued' AND run_at <= now())
		        OR (status = 'running' AND lease_until < now()))
		    ORDER BY priority DESC, run_at
		    FOR UPDATE SKIP LOCKED
		    LIMIT 1)
		  AND ($3::int IS NULL OR $3 > (
		    SELECT count(*) FROM jobs
		    WHERE queue = $1 AND status = 'running' AND lease_until >= now()))
		RETURNING id, queue, kind, payload, attempts, max_attempts, failures, COALESCE(parent_id, 0)`,
		queue, lease.Seconds(), limit).Scan(&j.ID, &j.Queue, &j.Kind, &j.Payload, &j.Attempt, &j.MaxAttempts,
		&j.Failures, &j.ParentID)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	return &j, nil
}

// Heartbeat extends the lease while a long job is still running.
func (q *Queue) Heartbeat(ctx context.Context, j *Job, lease time.Duration) error {
	return q.fenced(ctx, j, `
		UPDATE jobs SET lease_until = now() + make_interval(secs => $3), updated_at = now()
		WHERE id = $1 AND attempts = $2 AND status = 'running'`, lease.Seconds())
}

func (q *Queue) Complete(ctx context.Context, j *Job) error {
	if err := q.fenced(ctx, j, `
		UPDATE jobs SET status = 'succeeded', lease_until = NULL, updated_at = now()
		WHERE id = $1 AND attempts = $2 AND status = 'running'`); err != nil {
		return err
	}
	q.wakeParent(ctx, j)
	return nil
}

// Fail schedules a retry with exponential backoff, or moves the job to the
// dead state once it has used all its attempts.
func (q *Queue) Fail(ctx context.Context, j *Job, cause error) error {
	if err := q.fenced(ctx, j, `
		UPDATE jobs SET
		    status = CASE WHEN attempts >= max_attempts THEN 'dead' ELSE 'queued' END,
		    run_at = now() + make_interval(secs => $3),
		    lease_until = NULL, last_error = $4, failures = failures + 1, updated_at = now()
		WHERE id = $1 AND attempts = $2 AND status = 'running'`,
		Backoff(j.Failures+1).Seconds(), cause.Error()); err != nil {
		return err
	}
	q.wakeParent(ctx, j) // no-op unless this failure made the job dead
	return nil
}

// BuryExpired marks jobs dead whose worker died on their final attempt.
// Claim skips them (attempts = max_attempts), so without this they would sit
// in 'running' forever.
func (q *Queue) BuryExpired(ctx context.Context) (int64, error) {
	tag, err := q.pool.Exec(ctx, `
		UPDATE jobs SET status = 'dead', lease_until = NULL, updated_at = now(),
		       last_error = 'lease expired on final attempt'
		WHERE status = 'running' AND lease_until < now() AND attempts >= max_attempts`)
	return tag.RowsAffected(), err
}

func (q *Queue) fenced(ctx context.Context, j *Job, sql string, args ...any) error {
	tag, err := q.pool.Exec(ctx, sql, append([]any{j.ID, j.Attempt}, args...)...)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrLeaseLost
	}
	return nil
}

// Backoff is 2^failures seconds, capped at 5 minutes, with ±50% jitter so
// retries from a burst of failures do not all land at the same moment.
func Backoff(failures int) time.Duration {
	base := math.Min(math.Pow(2, float64(failures)), 300)
	return time.Duration(base * (0.5 + rand.Float64()) * float64(time.Second))
}

// Step runs fn once per job and saves its result. On a retry, a step that
// already finished returns its saved output instead of running again, so a
// crashed agent resumes where it stopped without repeating paid LLM calls.
func (q *Queue) Step(ctx context.Context, j *Job, name string, fn func(context.Context) (any, error)) (json.RawMessage, error) {
	var saved json.RawMessage
	err := q.pool.QueryRow(ctx,
		`SELECT output FROM steps WHERE job_id = $1 AND name = $2`, j.ID, name).Scan(&saved)
	if err == nil {
		q.stepsReplayed.Add(1)
		return saved, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return nil, err
	}

	q.stepsRan.Add(1) // counted even if fn fails: the work was still spent
	out, err := fn(ctx)
	if err != nil {
		return nil, err
	}
	b, err := json.Marshal(out)
	if err != nil {
		return nil, err
	}
	// If a stale worker raced us here, keep the first saved result so every
	// caller sees the same output for this step. The lookup must be a separate
	// statement (fresh snapshot): a CTE's fallback SELECT runs on the snapshot
	// taken before the INSERT's conflict wait and would not see the winner's row.
	if _, err := q.pool.Exec(ctx,
		`INSERT INTO steps (job_id, name, output) VALUES ($1, $2, $3) ON CONFLICT DO NOTHING`,
		j.ID, name, b); err != nil {
		return nil, err
	}
	err = q.pool.QueryRow(ctx,
		`SELECT output FROM steps WHERE job_id = $1 AND name = $2`, j.ID, name).Scan(&saved)
	return saved, err
}

type Status struct {
	ID          int64             `json:"id"`
	Queue       string            `json:"queue"`
	Kind        string            `json:"kind"`
	Status      string            `json:"status"`
	Attempts    int               `json:"attempts"`
	MaxAttempts int               `json:"max_attempts"`
	RunAt       time.Time         `json:"run_at"`
	LastError   *string           `json:"last_error"`
	WaitingFor  *string           `json:"waiting_for,omitempty"`
	Steps       []json.RawMessage `json:"steps"`
}

// Get returns a job and its saved steps, or nil if it does not exist.
func (q *Queue) Get(ctx context.Context, id int64) (*Status, error) {
	var s Status
	err := q.pool.QueryRow(ctx, `
		SELECT j.id, j.queue, j.kind, j.status, j.attempts, j.max_attempts, j.run_at, j.last_error, j.waiting_for,
		       COALESCE((SELECT json_agg(json_build_object('name', name, 'output', output, 'at', created_at)
		                 ORDER BY created_at) FROM steps WHERE job_id = j.id), '[]')
		FROM jobs j WHERE j.id = $1`, id).
		Scan(&s.ID, &s.Queue, &s.Kind, &s.Status, &s.Attempts, &s.MaxAttempts, &s.RunAt, &s.LastError, &s.WaitingFor, &s.Steps)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &s, nil
}
