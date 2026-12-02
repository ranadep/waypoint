package queue_test

import (
	"context"
	"testing"
	"time"

	"waypoint/internal/queue"
)

// Run with: DATABASE_URL=... go test -run '^$' -bench . ./internal/queue
// Numbers depend on the machine and on Postgres living in a local container.

func BenchmarkEnqueue(b *testing.B) {
	q := setup(b)
	ctx := context.Background()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if _, err := q.Enqueue(ctx, queue.NewJob{Kind: "bench"}); err != nil {
				b.Error(err)
				return
			}
		}
	})
}

// BenchmarkClaimComplete is the engine's ceiling: workers claiming and
// completing empty jobs concurrently, so every nanosecond is queue overhead.
func BenchmarkClaimComplete(b *testing.B) {
	q := setup(b)
	ctx := context.Background()
	for range b.N {
		if _, err := q.Enqueue(ctx, queue.NewJob{Kind: "bench"}); err != nil {
			b.Fatal(err)
		}
	}
	warm(q)
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			j, err := q.Claim(ctx, "default", time.Minute)
			if err != nil || j == nil {
				b.Errorf("claim: job=%v err=%v", j, err)
				return
			}
			if err := q.Complete(ctx, j); err != nil {
				b.Error(err)
				return
			}
		}
	})
}
