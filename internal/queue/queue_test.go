package queue_test

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"waypoint/internal/db"
	"waypoint/internal/queue"
)

// Integration tests: need a real Postgres. Run with `make test`.
func setup(t *testing.T) *queue.Queue {
	t.Helper()
	url := os.Getenv("DATABASE_URL")
	if url == "" {
		t.Skip("DATABASE_URL not set")
	}
	ctx := context.Background()
	pool, err := db.Open(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	if _, err := pool.Exec(ctx, `TRUNCATE jobs, steps`); err != nil {
		t.Fatal(err)
	}
	return queue.New(pool)
}

func claim(t *testing.T, q *queue.Queue, lease time.Duration) *queue.Job {
	t.Helper()
	j, err := q.Claim(context.Background(), "default", lease)
	if err != nil {
		t.Fatal(err)
	}
	return j
}

func TestRetryReplaysFinishedSteps(t *testing.T) {
	q := setup(t)
	ctx := context.Background()
	if _, err := q.Enqueue(ctx, queue.NewJob{Kind: "agent", MaxAttempts: 3}); err != nil {
		t.Fatal(err)
	}

	calls := 0
	expensive := func(context.Context) (any, error) { calls++; return map[string]int{"tokens": 512}, nil }

	j := claim(t, q, time.Minute)
	if _, err := q.Step(ctx, j, "plan", expensive); err != nil {
		t.Fatal(err)
	}
	if err := q.Fail(ctx, j, errors.New("tool call timed out")); err != nil {
		t.Fatal(err)
	}
	if again := claim(t, q, time.Minute); again != nil {
		t.Fatal("job claimed again before its backoff elapsed")
	}

	time.Sleep(3200 * time.Millisecond) // Backoff(1) is at most 2s × 1.5 = 3s
	j = claim(t, q, time.Minute)
	if j == nil || j.Attempt != 2 {
		t.Fatalf("want attempt 2 after backoff, got %+v", j)
	}
	out, err := q.Step(ctx, j, "plan", expensive)
	if err != nil {
		t.Fatal(err)
	}
	if calls != 1 {
		t.Fatalf("finished step ran %d times, want 1", calls)
	}
	if string(out) != `{"tokens": 512}` && string(out) != `{"tokens":512}` {
		t.Fatalf("replayed output = %s", out)
	}
	if err := q.Complete(ctx, j); err != nil {
		t.Fatal(err)
	}
}

func TestExpiredLeaseIsReclaimedAndStaleWorkerIsFenced(t *testing.T) {
	q := setup(t)
	ctx := context.Background()
	if _, err := q.Enqueue(ctx, queue.NewJob{Kind: "agent"}); err != nil {
		t.Fatal(err)
	}

	stale := claim(t, q, 200*time.Millisecond)
	if claim(t, q, time.Minute) != nil {
		t.Fatal("job with a live lease was claimed twice")
	}

	time.Sleep(400 * time.Millisecond) // the first worker "dies"
	fresh := claim(t, q, time.Minute)
	if fresh == nil || fresh.ID != stale.ID || fresh.Attempt != 2 {
		t.Fatalf("expired job not reclaimed: %+v", fresh)
	}

	if err := q.Complete(ctx, stale); !errors.Is(err, queue.ErrLeaseLost) {
		t.Fatalf("stale worker completed a reclaimed job: err = %v", err)
	}
	if err := q.Complete(ctx, fresh); err != nil {
		t.Fatal(err)
	}
}

func TestLastAttemptFailureGoesDead(t *testing.T) {
	q := setup(t)
	ctx := context.Background()
	id, err := q.Enqueue(ctx, queue.NewJob{Kind: "agent", MaxAttempts: 1})
	if err != nil {
		t.Fatal(err)
	}
	j := claim(t, q, time.Minute)
	if err := q.Fail(ctx, j, errors.New("boom")); err != nil {
		t.Fatal(err)
	}
	s, err := q.Get(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	if s.Status != "dead" || s.LastError == nil || *s.LastError != "boom" {
		t.Fatalf("want dead with error, got %+v", s)
	}
}

func TestBackoffGrowsAndIsCapped(t *testing.T) {
	for attempt, max := range map[int]time.Duration{1: 3 * time.Second, 4: 24 * time.Second, 20: 450 * time.Second} {
		for range 100 {
			if d := queue.Backoff(attempt); d <= 0 || d > max {
				t.Fatalf("Backoff(%d) = %v, want (0, %v]", attempt, d, max)
			}
		}
	}
}
