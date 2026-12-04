package queue

import (
	"context"
	"time"
)

// Stats feeds the dashboard. Counts are exact; throughput is succeeded jobs
// per minute over the last 30 minutes, oldest first, zero-filled.
type Stats struct {
	Counts     map[string]int `json:"counts"`
	Throughput []int          `json:"throughput"`
	Failed1h   int            `json:"failed_1h"`
	Queues     []QueueStat    `json:"queues"`
}

type QueueStat struct {
	Name       string `json:"name"`
	Depth      int    `json:"depth"`
	Running    int    `json:"running"`
	MaxRunning int    `json:"max_running"`
	// How long the oldest runnable job has waited: the signal that workers are
	// not keeping up. Delayed jobs that are not due yet do not count.
	OldestReadySeconds float64 `json:"oldest_ready_seconds"`
}

func (q *Queue) Stats(ctx context.Context) (*Stats, error) {
	s := &Stats{Counts: map[string]int{"queued": 0, "running": 0, "waiting": 0, "succeeded": 0, "dead": 0}, Throughput: make([]int, 30), Queues: []QueueStat{}}
	rows, err := q.pool.Query(ctx, `SELECT status, count(*) FROM jobs GROUP BY status`)
	if err != nil {
		return nil, err
	}
	for rows.Next() {
		var st string
		var n int
		if err := rows.Scan(&st, &n); err != nil {
			rows.Close()
			return nil, err
		}
		s.Counts[st] = n
	}
	rows.Close()
	if rows.Err() != nil {
		return nil, rows.Err()
	}

	// Bucket index 29 is the current minute.
	rows, err = q.pool.Query(ctx, `
		SELECT 29 - floor(extract(epoch FROM now() - updated_at) / 60)::int, count(*)
		FROM jobs WHERE status = 'succeeded' AND updated_at > now() - interval '30 minutes'
		GROUP BY 1`)
	if err != nil {
		return nil, err
	}
	for rows.Next() {
		var i, n int
		if err := rows.Scan(&i, &n); err != nil {
			rows.Close()
			return nil, err
		}
		if i >= 0 && i < 30 {
			s.Throughput[i] = n
		}
	}
	rows.Close()
	if rows.Err() != nil {
		return nil, rows.Err()
	}

	err = q.pool.QueryRow(ctx, `SELECT count(*) FROM jobs WHERE status = 'dead' AND updated_at > now() - interval '1 hour'`).Scan(&s.Failed1h)
	if err != nil {
		return nil, err
	}

	rows, err = q.pool.Query(ctx, `
		SELECT j.queue,
		       count(*) FILTER (WHERE j.status = 'queued'),
		       count(*) FILTER (WHERE j.status = 'running'),
		       COALESCE(max(qu.max_running), 0),
		       COALESCE(extract(epoch FROM now() - min(j.run_at) FILTER (WHERE j.status = 'queued' AND j.run_at <= now())), 0)::float8
		FROM jobs j LEFT JOIN queues qu ON qu.name = j.queue
		WHERE j.status IN ('queued', 'running') GROUP BY j.queue ORDER BY j.queue`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var qs QueueStat
		if err := rows.Scan(&qs.Name, &qs.Depth, &qs.Running, &qs.MaxRunning, &qs.OldestReadySeconds); err != nil {
			return nil, err
		}
		s.Queues = append(s.Queues, qs)
	}
	return s, rows.Err()
}

type Summary struct {
	ID          int64     `json:"id"`
	Queue       string    `json:"queue"`
	Kind        string    `json:"kind"`
	Status      string    `json:"status"`
	Attempts    int       `json:"attempts"`
	MaxAttempts int       `json:"max_attempts"`
	LastError   *string   `json:"last_error"`
	WaitingFor  *string   `json:"waiting_for,omitempty"`
	ParentID    *int64    `json:"parent_id,omitempty"`
	UpdatedAt   time.Time `json:"updated_at"`
}

// List returns the most recently changed jobs, optionally of one status.
func (q *Queue) List(ctx context.Context, status string, limit int) ([]Summary, error) {
	rows, err := q.pool.Query(ctx, `
		SELECT id, queue, kind, status, attempts, max_attempts, last_error, waiting_for, parent_id, updated_at
		FROM jobs WHERE ($1 = '' OR status = $1) ORDER BY updated_at DESC, id DESC LIMIT $2`, status, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []Summary{}
	for rows.Next() {
		var s Summary
		if err := rows.Scan(&s.ID, &s.Queue, &s.Kind, &s.Status, &s.Attempts, &s.MaxAttempts, &s.LastError, &s.WaitingFor, &s.ParentID, &s.UpdatedAt); err != nil {
			return nil, err
		}
		out = append(out, s)
	}
	return out, rows.Err()
}

// Retry gives a dead job exactly one more attempt. Attempts is the fencing
// token and never goes down, so the budget is raised instead; saved steps
// stay, so the retry replays them and resumes where the job died.
func (q *Queue) Retry(ctx context.Context, id int64) (bool, error) {
	tag, err := q.pool.Exec(ctx, `
		UPDATE jobs SET status = 'queued', max_attempts = attempts + 1, failures = 0,
		       run_at = now(), lease_until = NULL, updated_at = now()
		WHERE id = $1 AND status = 'dead'`, id)
	return tag.RowsAffected() == 1, err
}
