package main

import (
	"context"
	"log/slog"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"waypoint/internal/db"
	"waypoint/internal/queue"
	"waypoint/internal/worker"
)

// Runs a real pool over one job that fails then succeeds, and reads the result
// back through /metrics.
func TestMetricsEndpoint(t *testing.T) {
	url := os.Getenv("DATABASE_URL")
	if url == "" {
		t.Skip("DATABASE_URL not set")
	}
	ctx := context.Background()
	pool, err := db.Open(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	if _, err := pool.Exec(ctx, `TRUNCATE jobs, steps, queues, schedules`); err != nil {
		t.Fatal(err)
	}
	q := queue.New(pool)
	// A hostile queue name that nothing consumes, to check label escaping.
	if _, err := q.Enqueue(ctx, queue.NewJob{Queue: "a\"b\\c\nd", Kind: "x"}); err != nil {
		t.Fatal(err)
	}
	if _, err := q.Enqueue(ctx, queue.NewJob{Kind: "flaky", MaxAttempts: 3}); err != nil {
		t.Fatal(err)
	}

	p := &worker.Pool{Q: q, Queue: "default", Concurrency: 1, Lease: time.Second, Poll: 20 * time.Millisecond,
		Log: slog.New(slog.DiscardHandler),
		Handlers: map[string]worker.Handler{"flaky": func(ctx context.Context, q *queue.Queue, j *queue.Job) error {
			if _, err := q.Step(ctx, j, "paid", func(context.Context) (any, error) { return 1, nil }); err != nil {
				return err
			}
			if j.Attempt == 1 {
				return context.DeadlineExceeded
			}
			return nil
		}}}
	runCtx, stop := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() { p.Run(runCtx); close(done) }()
	for deadline := time.Now().Add(15 * time.Second); p.Metrics.Succeeded.Load() == 0 && time.Now().Before(deadline); {
		time.Sleep(50 * time.Millisecond)
	}
	stop()
	<-done

	rec := httptest.NewRecorder()
	routes(q, &p.Metrics).ServeHTTP(rec, httptest.NewRequest("GET", "/metrics", nil))
	body := rec.Body.String()
	for _, want := range []string{
		`waypoint_jobs{status="succeeded"} 1`,
		`waypoint_queue_depth{queue="a\"b\\c\nd"} 1`,
		`waypoint_attempts_total{outcome="succeeded"} 1`,
		`waypoint_attempts_total{outcome="failed"} 1`,
		`waypoint_steps_total{result="ran"} 1`,
		`waypoint_steps_total{result="replayed"} 1`,
		`waypoint_attempt_duration_seconds_bucket{le="+Inf"} 2`,
		`waypoint_attempt_duration_seconds_count 2`,
	} {
		if !strings.Contains(body, want+"\n") {
			t.Errorf("missing %s", want)
		}
	}
	if t.Failed() {
		t.Log(body)
	}
}
