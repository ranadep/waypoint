package queue_test

import (
	"context"
	"errors"
	"os"
	"sync"
	"testing"
	"time"

	"waypoint/internal/db"
	"waypoint/internal/queue"
)

// Integration tests: need a real Postgres. Run with `make test`.
func setup(t testing.TB) *queue.Queue {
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
	if _, err := pool.Exec(ctx, `TRUNCATE jobs, steps, queues, schedules`); err != nil {
		t.Fatal(err)
	}
	return queue.New(pool)
}

// sql runs a statement directly, to set up states the API cannot reach.
func sql(t *testing.T, query string, args ...any) {
	t.Helper()
	pool, err := db.Open(context.Background(), os.Getenv("DATABASE_URL"))
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	if _, err := pool.Exec(context.Background(), query, args...); err != nil {
		t.Fatal(err)
	}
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

func TestDelayedJobWaitsForRunAt(t *testing.T) {
	q := setup(t)
	at := time.Now().Add(time.Second)
	if _, err := q.Enqueue(context.Background(), queue.NewJob{Kind: "agent", RunAt: &at}); err != nil {
		t.Fatal(err)
	}
	if claim(t, q, time.Minute) != nil {
		t.Fatal("delayed job claimed before run_at")
	}
	time.Sleep(1200 * time.Millisecond)
	if claim(t, q, time.Minute) == nil {
		t.Fatal("delayed job not claimable after run_at")
	}
}

func TestIdempotencyKeyDedupesConcurrentEnqueues(t *testing.T) {
	q := setup(t)
	ids := make([]int64, 10)
	var wg sync.WaitGroup
	for i := range ids {
		wg.Go(func() {
			id, err := q.Enqueue(context.Background(), queue.NewJob{Kind: "agent", IdempotencyKey: "order-42"})
			if err != nil {
				t.Error(err)
			}
			ids[i] = id
		})
	}
	wg.Wait()
	for _, id := range ids {
		if id == 0 || id != ids[0] {
			t.Fatalf("want one job id for one key, got %v", ids)
		}
	}
	if claim(t, q, time.Minute) == nil || claim(t, q, time.Minute) != nil {
		t.Fatal("want exactly one job created")
	}
}

func TestConcurrentStepsAgreeOnOneOutput(t *testing.T) {
	q := setup(t)
	ctx := context.Background()
	if _, err := q.Enqueue(ctx, queue.NewJob{Kind: "agent"}); err != nil {
		t.Fatal(err)
	}
	j := claim(t, q, time.Minute)

	// Warm the pool's connections first, as in the queue-limit test above:
	// otherwise the calls queue up on one connection and never race.
	var wg sync.WaitGroup
	for range 20 {
		wg.Go(func() { _, _ = q.Get(ctx, 0) })
	}
	wg.Wait()

	var mu sync.Mutex
	var outs []string
	var errs []error
	for i := range 20 {
		wg.Go(func() {
			out, err := q.Step(ctx, j, "plan", func(context.Context) (any, error) {
				return map[string]int{"tokens": i}, nil // a distinct value per caller
			})
			mu.Lock()
			outs = append(outs, string(out))
			errs = append(errs, err)
			mu.Unlock()
		})
	}
	wg.Wait()

	for _, err := range errs {
		if err != nil {
			t.Fatalf("Step returned an error instead of the saved output: %v", err)
		}
	}
	for _, out := range outs {
		if out != outs[0] {
			t.Fatalf("callers disagree on the saved step output: %v", outs)
		}
	}
}

func TestQueueLimitHoldsUnderConcurrentClaims(t *testing.T) {
	q := setup(t)
	ctx := context.Background()
	if err := q.SetLimit(ctx, "default", 3); err != nil {
		t.Fatal(err)
	}
	for range 20 {
		if _, err := q.Enqueue(ctx, queue.NewJob{Kind: "agent"}); err != nil {
			t.Fatal(err)
		}
	}

	warm(q)
	var wg sync.WaitGroup

	var mu sync.Mutex
	var got []*queue.Job
	for range 20 {
		wg.Go(func() {
			j, err := q.Claim(ctx, "default", time.Minute)
			if err != nil {
				t.Error(err)
			}
			if j != nil {
				mu.Lock()
				got = append(got, j)
				mu.Unlock()
			}
		})
	}
	wg.Wait()
	if len(got) != 3 {
		t.Fatalf("limit 3, but %d jobs were claimed concurrently", len(got))
	}

	// Finishing one frees a slot.
	if err := q.Complete(ctx, got[0]); err != nil {
		t.Fatal(err)
	}
	if claim(t, q, time.Minute) == nil {
		t.Fatal("slot not freed after completion")
	}
	if claim(t, q, time.Minute) != nil {
		t.Fatal("claimed past the limit")
	}
}

func TestRetryDeadJobResumesFromSavedSteps(t *testing.T) {
	q := setup(t)
	ctx := context.Background()
	id, _ := q.Enqueue(ctx, queue.NewJob{Kind: "agent", MaxAttempts: 1})
	j := claim(t, q, time.Minute)
	if _, err := q.Step(ctx, j, "a", func(context.Context) (any, error) { return 1, nil }); err != nil {
		t.Fatal(err)
	}
	if err := q.Fail(ctx, j, errors.New("boom")); err != nil {
		t.Fatal(err)
	}
	if ok, _ := q.Retry(ctx, id); !ok {
		t.Fatal("dead job should be retryable")
	}
	if ok, _ := q.Retry(ctx, id); ok {
		t.Fatal("a queued job must not be retryable")
	}
	j2 := claim(t, q, time.Minute)
	if j2 == nil || j2.Attempt != 2 {
		t.Fatalf("attempt must keep rising (fencing token), got %+v", j2)
	}
	ran := false
	if _, err := q.Step(ctx, j2, "a", func(context.Context) (any, error) { ran = true; return 2, nil }); err != nil || ran {
		t.Fatalf("step a must replay, ran=%v err=%v", ran, err)
	}
	// The old attempt is fenced out.
	if err := q.Complete(ctx, j); !errors.Is(err, queue.ErrLeaseLost) {
		t.Fatalf("stale worker must lose its lease, got %v", err)
	}
}

func TestStatsAndList(t *testing.T) {
	q := setup(t)
	ctx := context.Background()
	// An idle system must serialise queues as [] (the dashboard reads .length), not null.
	if s, err := q.Stats(ctx); err != nil || s.Queues == nil {
		t.Fatalf("idle stats: %+v %v", s, err)
	}
	q.Enqueue(ctx, queue.NewJob{Kind: "a"})
	q.Enqueue(ctx, queue.NewJob{Kind: "b"})
	j := claim(t, q, time.Minute)
	if err := q.Complete(ctx, j); err != nil {
		t.Fatal(err)
	}
	s, err := q.Stats(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if s.Counts["queued"] != 1 || s.Counts["succeeded"] != 1 || s.Throughput[29] != 1 || len(s.Queues) != 1 || s.Queues[0].Depth != 1 {
		t.Fatalf("unexpected stats %+v", s)
	}
	l, err := q.List(ctx, "succeeded", 10)
	if err != nil || len(l) != 1 {
		t.Fatalf("list: %v %v", l, err)
	}
}

// Oldest-ready age must follow due jobs only, or a job scheduled for later
// would read as a backlog.
func TestStatsOldestReadyIgnoresDelayedJobs(t *testing.T) {
	q := setup(t)
	ctx := context.Background()
	later := time.Now().Add(time.Hour)
	if _, err := q.Enqueue(ctx, queue.NewJob{Kind: "a", RunAt: &later}); err != nil {
		t.Fatal(err)
	}
	oldest := func() float64 {
		s, err := q.Stats(ctx)
		if err != nil || len(s.Queues) != 1 {
			t.Fatalf("stats: %+v %v", s, err)
		}
		return s.Queues[0].OldestReadySeconds
	}
	if got := oldest(); got != 0 {
		t.Fatalf("only a delayed job: want 0, got %v", got)
	}
	due := time.Now().Add(-time.Minute)
	if _, err := q.Enqueue(ctx, queue.NewJob{Kind: "b", RunAt: &due}); err != nil {
		t.Fatal(err)
	}
	if got := oldest(); got < 55 || got > 120 {
		t.Fatalf("job due a minute ago: got %v seconds", got)
	}
}
