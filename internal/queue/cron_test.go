package queue_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"waypoint/internal/queue"
)

func TestCronNext(t *testing.T) {
	at := func(s string) time.Time {
		v, err := time.Parse("2006-01-02 15:04", s)
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
	for _, c := range []struct{ expr, from, want string }{
		{"*/15 * * * *", "2026-11-30 10:07", "2026-11-30 10:15"},
		{"*/15 * * * *", "2026-11-30 10:15", "2026-11-30 10:30"}, // strictly after
		{"0 9 * * 1-5", "2026-11-27 10:00", "2026-11-30 09:00"},  // Fri after 9 -> Mon
		{"0 0 1 * *", "2026-12-15 08:00", "2027-01-01 00:00"},    // year rollover
		{"30 2 * * 7", "2026-11-27 00:00", "2026-11-29 02:30"},   // 7 is Sunday
		{"0 0 13 * 5", "2026-12-04 00:00", "2026-12-11 00:00"},   // both day fields set: Friday...
		{"0 0 13 * 5", "2026-12-11 00:00", "2026-12-13 00:00"},   // ...or the 13th
		{"0 0 29 2 *", "2026-03-01 00:00", "2028-02-29 00:00"},   // leap day
		{"5/20 9-17/4 * * *", "2026-11-30 13:46", "2026-11-30 17:05"},
	} {
		cr, err := queue.ParseCron(c.expr)
		if err != nil {
			t.Fatalf("%s: %v", c.expr, err)
		}
		if got := cr.Next(at(c.from)); !got.Equal(at(c.want)) {
			t.Errorf("%q after %s = %s, want %s", c.expr, c.from, got.Format("2006-01-02 15:04 Mon"), c.want)
		}
	}
}

func TestParseCronRejectsBadExpressions(t *testing.T) {
	for _, expr := range []string{"", "* * * *", "60 * * * *", "*/0 * * * *", "5-1 * * * *", "a * * * *", "0 0 31 2 *"} {
		if _, err := queue.ParseCron(expr); err == nil {
			t.Errorf("ParseCron(%q) accepted", expr)
		}
	}
}

func TestScheduleFiresOnceAcrossConcurrentFirers(t *testing.T) {
	q := setup(t)
	ctx := context.Background()
	later := time.Now().Add(24 * time.Hour) // a template run_at must not delay the runs
	if err := q.SetSchedule(ctx, "nightly", "0 3 * * *", queue.NewJob{Kind: "report", RunAt: &later}); err != nil {
		t.Fatal(err)
	}
	// Every instance was down for three days: three runs missed.
	sql(t, `UPDATE schedules SET next_run_at = now() - interval '3 days'`)
	warm(q)

	var mu sync.Mutex
	fired := 0
	var wg sync.WaitGroup
	for range 10 {
		wg.Go(func() {
			n, err := q.FireDue(ctx)
			if err != nil {
				t.Error(err)
			}
			mu.Lock()
			fired += n
			mu.Unlock()
		})
	}
	wg.Wait()
	if fired != 1 {
		t.Fatalf("missed runs fired %d times, want once", fired)
	}
	if j := claim(t, q, time.Minute); j == nil || j.Kind != "report" {
		t.Fatalf("want the scheduled job, got %+v", j)
	}
	if claim(t, q, time.Minute) != nil {
		t.Fatal("more than one job enqueued")
	}
	if n, err := q.FireDue(ctx); n != 0 || err != nil {
		t.Fatalf("schedule not advanced past now: fired %d, err %v", n, err)
	}
}
