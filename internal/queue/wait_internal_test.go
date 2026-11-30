package queue

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"testing"
	"time"

	"waypoint/internal/db"
)

// These tests force the lost-wakeup interleaving that concurrency alone almost
// never hits: what the job waits for becomes ready after the job checked, and
// its wake runs while the job is still 'running', so it does nothing. Then the
// job parks. Park's own wake must catch it.

func setupInternal(t *testing.T) *Queue {
	t.Helper()
	url := os.Getenv("DATABASE_URL")
	if url == "" {
		t.Skip("DATABASE_URL not set")
	}
	pool, err := db.Open(context.Background(), url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	if _, err := pool.Exec(context.Background(), `TRUNCATE jobs, steps, queues, schedules`); err != nil {
		t.Fatal(err)
	}
	return New(pool)
}

func claimOne(t *testing.T, q *Queue) *Job {
	t.Helper()
	j, err := q.Claim(context.Background(), "default", time.Minute)
	if err != nil || j == nil {
		t.Fatalf("claim: %v, %v", j, err)
	}
	return j
}

func assertStatus(t *testing.T, q *Queue, id int64, want string) {
	t.Helper()
	if s, err := q.Get(context.Background(), id); err != nil || s.Status != want {
		t.Fatalf("job %d: want %s, got %+v (%v)", id, want, s, err)
	}
}

func TestSignalBetweenCheckAndParkIsNotLost(t *testing.T) {
	q := setupInternal(t)
	ctx := context.Background()
	id, _ := q.Enqueue(ctx, NewJob{Kind: "agent"})
	j := claimOne(t, q)

	// WaitSignal has checked and found nothing; now the signal lands.
	if _, err := q.Signal(ctx, id, "approve", json.RawMessage(`{}`)); err != nil {
		t.Fatal(err)
	}
	if err := q.park(ctx, j, "signal:approve"); !errors.Is(err, ErrPaused) {
		t.Fatalf("want ErrPaused, got %v", err)
	}
	assertStatus(t, q, id, "queued")
}

func TestChildFinishingBetweenCheckAndParkIsNotLost(t *testing.T) {
	q := setupInternal(t)
	ctx := context.Background()
	pid, _ := q.Enqueue(ctx, NewJob{Kind: "parent"})
	parent := claimOne(t, q)
	if _, err := q.Enqueue(ctx, NewJob{Kind: "child", ParentID: pid}); err != nil {
		t.Fatal(err)
	}

	// FanOut has seen the child pending; now the child finishes.
	if err := q.Complete(ctx, claimOne(t, q)); err != nil {
		t.Fatal(err)
	}
	if err := q.park(ctx, parent, "children"); !errors.Is(err, ErrPaused) {
		t.Fatalf("want ErrPaused, got %v", err)
	}
	assertStatus(t, q, pid, "queued")
}
