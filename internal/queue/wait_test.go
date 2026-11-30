package queue_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"waypoint/internal/queue"
)

// warm opens the pool's connections so that concurrent calls actually overlap.
func warm(q *queue.Queue) {
	var wg sync.WaitGroup
	for range 20 {
		wg.Go(func() { _, _ = q.Get(context.Background(), 0) })
	}
	wg.Wait()
}

func status(t *testing.T, q *queue.Queue, id int64) *queue.Status {
	t.Helper()
	s, err := q.Get(context.Background(), id)
	if err != nil || s == nil {
		t.Fatalf("get %d: %v", id, err)
	}
	return s
}

func TestSignalResumesPausedJob(t *testing.T) {
	q := setup(t)
	ctx := context.Background()
	id, err := q.Enqueue(ctx, queue.NewJob{Kind: "agent", MaxAttempts: 2})
	if err != nil {
		t.Fatal(err)
	}

	j := claim(t, q, time.Minute)
	if _, err := q.WaitSignal(ctx, j, "approve"); !errors.Is(err, queue.ErrPaused) {
		t.Fatalf("want ErrPaused, got %v", err)
	}
	if s := status(t, q, id); s.Status != "waiting" || s.MaxAttempts != 3 {
		t.Fatalf("want waiting with the pause not using up a retry, got %+v", s)
	}
	if claim(t, q, time.Minute) != nil {
		t.Fatal("waiting job was claimed")
	}

	if found, err := q.Signal(ctx, id, "approve", json.RawMessage(`{"approved": true}`)); !found || err != nil {
		t.Fatalf("signal: found %v, err %v", found, err)
	}
	again := claim(t, q, time.Minute)
	if again == nil || again.Attempt != 2 {
		t.Fatalf("want attempt 2 after the signal, got %+v", again)
	}
	out, err := q.WaitSignal(ctx, again, "approve")
	if err != nil || string(out) != `{"approved": true}` {
		t.Fatalf("WaitSignal after signal = %s, %v", out, err)
	}
	if err := q.Complete(ctx, j); !errors.Is(err, queue.ErrLeaseLost) {
		t.Fatalf("pre-pause attempt still holds the job: %v", err)
	}
	if err := q.Complete(ctx, again); err != nil {
		t.Fatal(err)
	}
	if found, _ := q.Signal(ctx, 1<<40, "approve", json.RawMessage(`{}`)); found {
		t.Fatal("signal to a missing job reported found")
	}
}

func TestFanOutParksParentUntilChildrenFinish(t *testing.T) {
	q := setup(t)
	ctx := context.Background()
	pid, err := q.Enqueue(ctx, queue.NewJob{Kind: "parent"})
	if err != nil {
		t.Fatal(err)
	}
	parent := claim(t, q, time.Minute)
	kids := []queue.NewJob{{Kind: "child"}, {Kind: "child"}, {Kind: "child", MaxAttempts: 1}}
	if _, err := q.FanOut(ctx, parent, "kids", kids); !errors.Is(err, queue.ErrPaused) {
		t.Fatalf("want ErrPaused, got %v", err)
	}

	var children []*queue.Job
	for range 3 {
		children = append(children, claim(t, q, time.Minute))
	}
	if claim(t, q, time.Minute) != nil {
		t.Fatal("waiting parent was claimed")
	}
	for i, c := range children {
		if c == nil || c.Kind != "child" {
			t.Fatalf("claim %d: want a child, got %+v", i, c)
		}
		if c.MaxAttempts == 1 {
			err = q.Fail(ctx, c, errors.New("boom")) // last attempt: dead
		} else {
			err = q.Complete(ctx, c)
		}
		if err != nil {
			t.Fatal(err)
		}
		if s := status(t, q, pid); (s.Status == "waiting") != (i < 2) {
			t.Fatalf("after %d of 3 children finished, parent is %s", i+1, s.Status)
		}
	}

	again := claim(t, q, time.Minute)
	if again == nil || again.ID != pid {
		t.Fatalf("parent not re-queued, got %+v", again)
	}
	got, err := q.FanOut(ctx, again, "kids", kids)
	if err != nil {
		t.Fatal(err)
	}
	dead := 0
	for i, s := range got {
		if s.ID != children[i].ID {
			t.Fatalf("re-run created new children: %d != %d", s.ID, children[i].ID)
		}
		if s.Status == "dead" {
			dead++
		}
	}
	if len(got) != 3 || dead != 1 {
		t.Fatalf("want 3 children with 1 dead, got %+v", got)
	}
}

func TestFanInSurvivesChildrenFinishingTogether(t *testing.T) {
	q := setup(t)
	ctx := context.Background()
	pid, _ := q.Enqueue(ctx, queue.NewJob{Kind: "parent"})
	parent := claim(t, q, time.Minute)
	if _, err := q.FanOut(ctx, parent, "kids", make([]queue.NewJob, 30)); !errors.Is(err, queue.ErrPaused) {
		t.Fatalf("want ErrPaused, got %v", err)
	}
	var children []*queue.Job
	for range 30 {
		children = append(children, claim(t, q, time.Minute))
	}
	warm(q)

	var wg sync.WaitGroup
	for _, c := range children {
		wg.Go(func() {
			if err := q.Complete(ctx, c); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if s := status(t, q, pid); s.Status != "queued" {
		t.Fatalf("all children done, parent is %s", s.Status)
	}
}

// If a worker dies after a child commits but before it wakes the parent, the
// sweeper's WakeReady must notice.
func TestWakeReadyRecoversLostWake(t *testing.T) {
	q := setup(t)
	ctx := context.Background()
	pid, _ := q.Enqueue(ctx, queue.NewJob{Kind: "parent"})
	parent := claim(t, q, time.Minute)
	if _, err := q.FanOut(ctx, parent, "kids", make([]queue.NewJob, 1)); !errors.Is(err, queue.ErrPaused) {
		t.Fatalf("want ErrPaused, got %v", err)
	}
	sql(t, `UPDATE jobs SET status = 'succeeded' WHERE parent_id = $1`, pid) // completed, wake lost

	if s := status(t, q, pid); s.Status != "waiting" {
		t.Fatalf("setup: parent is %s", s.Status)
	}
	if n, err := q.WakeReady(ctx); n != 1 || err != nil {
		t.Fatalf("WakeReady = %d, %v", n, err)
	}
	if s := status(t, q, pid); s.Status != "queued" {
		t.Fatalf("parent is %s after WakeReady", s.Status)
	}
}

func TestPausesDoNotLengthenRetryBackoff(t *testing.T) {
	q := setup(t)
	ctx := context.Background()
	id, _ := q.Enqueue(ctx, queue.NewJob{Kind: "agent"})
	for i := range 6 {
		j := claim(t, q, time.Minute)
		name := fmt.Sprint("approval-", i)
		if _, err := q.WaitSignal(ctx, j, name); !errors.Is(err, queue.ErrPaused) {
			t.Fatalf("want ErrPaused, got %v", err)
		}
		if _, err := q.Signal(ctx, id, name, json.RawMessage(`{}`)); err != nil {
			t.Fatal(err)
		}
	}
	j := claim(t, q, time.Minute)
	if j == nil || j.Attempt != 7 || j.Failures != 0 {
		t.Fatalf("want attempt 7 with no failures, got %+v", j)
	}
	if err := q.Fail(ctx, j, errors.New("429")); err != nil {
		t.Fatal(err)
	}
	// First real failure: Backoff(1) is at most 3s. Backoff(7) would be over a minute.
	if wait := time.Until(status(t, q, id).RunAt); wait > 3200*time.Millisecond {
		t.Fatalf("first failure after 6 pauses backs off %v", wait)
	}
}
