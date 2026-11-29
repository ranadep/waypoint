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
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// ErrLeaseLost means another worker now owns the job (our lease expired and
// it was reclaimed). The caller must stop working on it.
var ErrLeaseLost = errors.New("queue: lease lost")

type Queue struct {
	pool *pgxpool.Pool
}

func New(pool *pgxpool.Pool) *Queue { return &Queue{pool: pool} }

type NewJob struct {
	Queue       string          `json:"queue"`
	Kind        string          `json:"kind"`
	Payload     json.RawMessage `json:"payload"`
	Priority    int             `json:"priority"`
	MaxAttempts int             `json:"max_attempts"`
	RunAt       *time.Time      `json:"run_at"`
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
}

func (q *Queue) Enqueue(ctx context.Context, j NewJob) (int64, error) {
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
	err := q.pool.QueryRow(ctx, `
		INSERT INTO jobs (queue, kind, payload, priority, max_attempts, run_at)
		VALUES ($1, $2, $3, $4, $5, COALESCE($6::timestamptz, now())) RETURNING id`,
		j.Queue, j.Kind, j.Payload, j.Priority, j.MaxAttempts, j.RunAt).Scan(&id)
	return id, err
}

// Claim takes the next ready job on a queue and leases it. A job is ready when
// it is queued and due, or running with an expired lease (its worker died).
// SKIP LOCKED lets many workers claim concurrently without blocking each other.
// Returns nil, nil when nothing is ready.
func (q *Queue) Claim(ctx context.Context, queue string, lease time.Duration) (*Job, error) {
	var j Job
	err := q.pool.QueryRow(ctx, `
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
		RETURNING id, queue, kind, payload, attempts, max_attempts`,
		queue, lease.Seconds()).Scan(&j.ID, &j.Queue, &j.Kind, &j.Payload, &j.Attempt, &j.MaxAttempts)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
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
	return q.fenced(ctx, j, `
		UPDATE jobs SET status = 'succeeded', lease_until = NULL, updated_at = now()
		WHERE id = $1 AND attempts = $2 AND status = 'running'`)
}

// Fail schedules a retry with exponential backoff, or moves the job to the
// dead state once it has used all its attempts.
func (q *Queue) Fail(ctx context.Context, j *Job, cause error) error {
	return q.fenced(ctx, j, `
		UPDATE jobs SET
		    status = CASE WHEN attempts >= max_attempts THEN 'dead' ELSE 'queued' END,
		    run_at = now() + make_interval(secs => $3),
		    lease_until = NULL, last_error = $4, updated_at = now()
		WHERE id = $1 AND attempts = $2 AND status = 'running'`,
		Backoff(j.Attempt).Seconds(), cause.Error())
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

// Backoff is 2^attempt seconds, capped at 5 minutes, with ±50% jitter so
// retries from a burst of failures do not all land at the same moment.
func Backoff(attempt int) time.Duration {
	base := math.Min(math.Pow(2, float64(attempt)), 300)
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
		return saved, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return nil, err
	}

	out, err := fn(ctx)
	if err != nil {
		return nil, err
	}
	b, err := json.Marshal(out)
	if err != nil {
		return nil, err
	}
	// If a stale worker raced us here, keep the first saved result so every
	// caller sees the same output for this step.
	err = q.pool.QueryRow(ctx, `
		WITH ins AS (
		    INSERT INTO steps (job_id, name, output) VALUES ($1, $2, $3)
		    ON CONFLICT DO NOTHING RETURNING output)
		SELECT output FROM ins
		UNION ALL SELECT output FROM steps WHERE job_id = $1 AND name = $2
		LIMIT 1`, j.ID, name, b).Scan(&saved)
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
	Steps       []json.RawMessage `json:"steps"`
}

// Get returns a job and its saved steps, or nil if it does not exist.
func (q *Queue) Get(ctx context.Context, id int64) (*Status, error) {
	var s Status
	err := q.pool.QueryRow(ctx, `
		SELECT j.id, j.queue, j.kind, j.status, j.attempts, j.max_attempts, j.run_at, j.last_error,
		       COALESCE((SELECT json_agg(json_build_object('name', name, 'output', output, 'at', created_at)
		                 ORDER BY created_at) FROM steps WHERE job_id = j.id), '[]')
		FROM jobs j WHERE j.id = $1`, id).
		Scan(&s.ID, &s.Queue, &s.Kind, &s.Status, &s.Attempts, &s.MaxAttempts, &s.RunAt, &s.LastError, &s.Steps)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &s, nil
}
