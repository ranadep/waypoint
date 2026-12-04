package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"waypoint/internal/db"
	"waypoint/internal/queue"
)

// A failure on the third call must retry only that call.
func TestResearchAgentReplaysPaidSteps(t *testing.T) {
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
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if n := calls.Add(1); n == 3 {
			http.Error(w, `{"error":"overloaded"}`, http.StatusTooManyRequests)
			return
		}
		w.Write([]byte(`{"content":[{"type":"text","text":"ok"}]}`))
	}))
	defer srv.Close()

	q := queue.New(pool)
	id, _ := q.Enqueue(ctx, queue.NewJob{Kind: "agent.research", Payload: []byte(`{"question":"why?"}`), MaxAttempts: 3})
	h := researchAgent(&claude{url: srv.URL, key: "k", model: "m", http: srv.Client()})

	j, _ := q.Claim(ctx, "default", time.Minute)
	if err := h(ctx, q, j); err == nil {
		t.Fatal("want the 429 to fail the first attempt")
	}
	if err := q.Fail(ctx, j, context.Canceled); err != nil {
		t.Fatal(err)
	}
	pool.Exec(ctx, `UPDATE jobs SET run_at = now() WHERE id = $1`, id)
	j, _ = q.Claim(ctx, "default", time.Minute)
	if err := h(ctx, q, j); err != nil {
		t.Fatal(err)
	}
	if got := calls.Load(); got != 4 {
		t.Fatalf("want 4 API calls (3 + 1 retry), got %d", got)
	}
}

func TestClaudeAskHandlesNonTextAndEmpty(t *testing.T) {
	reply := ""
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.Write([]byte(reply)) }))
	defer srv.Close()
	c := &claude{url: srv.URL, key: "k", model: "m", http: srv.Client()}

	reply = `{"content":[{"type":"thinking","thinking":"hm"},{"type":"text","text":"hello"}]}`
	if got, err := c.ask(context.Background(), "x"); err != nil || got != "hello" {
		t.Fatalf("thinking block first: got %q, %v", got, err)
	}
	reply = `{"content":[],"stop_reason":"end_turn"}`
	if _, err := c.ask(context.Background(), "x"); err == nil {
		t.Fatal("an empty answer must be an error so the step is retried")
	}
}
