package queue

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
)

// ErrPaused is returned by WaitSignal and FanOut after they park the job until
// what it waits for is ready. The handler must return it; the worker then
// leaves the job alone, and it runs again (replaying finished steps) on wake.
// A parked job holds no worker.
var ErrPaused = errors.New("queue: job paused")

// ready is true for a waiting job whose wait is over. Every wake, fast path or
// sweeper, uses this one predicate.
const ready = `(
    (waiting_for = 'children' AND NOT EXISTS (
        SELECT 1 FROM jobs c WHERE c.parent_id = jobs.id AND c.status NOT IN ('succeeded', 'dead')))
 OR (starts_with(waiting_for, 'signal:') AND EXISTS (
        SELECT 1 FROM steps s WHERE s.job_id = jobs.id AND s.name = substr(waiting_for, 8))))`

// wake re-queues job id if it is waiting and ready.
//
// No wakeup is lost: each side commits its write and then runs a wake in a new
// statement. The waiter parks then wakes itself; the signaller (or finishing
// child) writes then wakes the waiter. Each wake's snapshot is taken after its
// own side committed, so at least one of them sees both writes. A crash between
// the write and the wake is caught by WakeReady in the sweeper.
func (q *Queue) wake(ctx context.Context, id int64) error {
	_, err := q.pool.Exec(ctx, `
		UPDATE jobs SET status = 'queued', run_at = now(), waiting_for = NULL, updated_at = now()
		WHERE id = $1 AND status = 'waiting' AND `+ready, id)
	return err
}

// wakeParent runs after a child's result is saved. Its error is dropped on
// purpose: the result is safe, and the sweeper's WakeReady retries the wake.
func (q *Queue) wakeParent(ctx context.Context, j *Job) {
	if j.ParentID != 0 {
		_ = q.wake(ctx, j.ParentID)
	}
}

// WakeReady re-queues every waiting job whose wait is over. The sweeper runs
// it to recover wakes lost to a crash.
func (q *Queue) WakeReady(ctx context.Context) (int64, error) {
	tag, err := q.pool.Exec(ctx, `
		UPDATE jobs SET status = 'queued', run_at = now(), waiting_for = NULL, updated_at = now()
		WHERE status = 'waiting' AND `+ready)
	return tag.RowsAffected(), err
}

func (q *Queue) park(ctx context.Context, j *Job, waitingFor string) error {
	// A pause must not use up a retry, yet the attempt number is the fencing
	// token and may only grow, so raise max_attempts rather than lower attempts.
	if err := q.fenced(ctx, j, `
		UPDATE jobs SET status = 'waiting', waiting_for = $3, lease_until = NULL,
		       max_attempts = max_attempts + 1, updated_at = now()
		WHERE id = $1 AND attempts = $2 AND status = 'running'`, waitingFor); err != nil {
		return err
	}
	if err := q.wake(ctx, j.ID); err != nil {
		return err
	}
	return ErrPaused
}

// WaitSignal returns the payload sent to this job with Signal(name), such as a
// human's approval. If none has arrived yet it parks the job and returns
// ErrPaused. Signals share the steps table, so name must not clash with a step.
func (q *Queue) WaitSignal(ctx context.Context, j *Job, name string) (json.RawMessage, error) {
	var out json.RawMessage
	err := q.pool.QueryRow(ctx,
		`SELECT output FROM steps WHERE job_id = $1 AND name = $2`, j.ID, name).Scan(&out)
	if !errors.Is(err, pgx.ErrNoRows) {
		return out, err
	}
	return nil, q.park(ctx, j, "signal:"+name)
}

// Signal delivers payload to the job's WaitSignal(name) and wakes it. The
// first signal for a name wins; later ones are ignored. It may arrive before
// the job waits. Returns false if the job does not exist.
func (q *Queue) Signal(ctx context.Context, id int64, name string, payload json.RawMessage) (bool, error) {
	var exists bool
	if err := q.pool.QueryRow(ctx,
		`SELECT EXISTS (SELECT 1 FROM jobs WHERE id = $1)`, id).Scan(&exists); err != nil || !exists {
		return false, err
	}
	if _, err := q.pool.Exec(ctx, `
		INSERT INTO steps (job_id, name, output) VALUES ($1, $2, $3) ON CONFLICT DO NOTHING`,
		id, name, payload); err != nil {
		return true, err
	}
	return true, q.wake(ctx, id)
}

// FanOut enqueues children as jobs of their own and returns their final state,
// saved steps included, once every child has succeeded or died. Until then it
// parks the parent and returns ErrPaused. Each child has an idempotency key
// derived from the parent, name and index, so a re-run never duplicates them.
func (q *Queue) FanOut(ctx context.Context, j *Job, name string, children []NewJob) ([]*Status, error) {
	ids := make([]int64, len(children))
	for i, c := range children {
		c.ParentID = j.ID
		c.IdempotencyKey = fmt.Sprintf("fanout:%d:%s:%d", j.ID, name, i)
		id, err := q.Enqueue(ctx, c)
		if err != nil {
			return nil, err
		}
		ids[i] = id
	}

	var pending bool
	if err := q.pool.QueryRow(ctx, `
		SELECT EXISTS (SELECT 1 FROM jobs WHERE id = ANY($1) AND status NOT IN ('succeeded', 'dead'))`,
		ids).Scan(&pending); err != nil {
		return nil, err
	}
	if pending {
		return nil, q.park(ctx, j, "children")
	}

	out := make([]*Status, len(ids))
	for i, id := range ids {
		s, err := q.Get(ctx, id)
		if err != nil {
			return nil, err
		}
		out[i] = s
	}
	return out, nil
}
