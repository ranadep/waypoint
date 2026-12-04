package main

import (
	"bytes"
	"fmt"
	"net/http"
	"strings"

	"waypoint/internal/queue"
	"waypoint/internal/worker"
)

// Queue names come from API callers, so they are escaped as the text format requires.
var label = strings.NewReplacer(`\`, `\\`, `"`, `\"`, "\n", `\n`)

// metrics serves the Prometheus text format by hand, to keep pgx the only
// dependency. Gauges are read from Postgres, so every instance reports the same
// values (do not sum them); counters belong to this process (do sum them).
// shortcut: each scrape counts the whole jobs table; cache or keep running
// totals once finished jobs reach the millions.
func metrics(q *queue.Queue, m *worker.Metrics) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		s, err := q.Stats(r.Context())
		if err != nil {
			http.Error(w, "could not load stats", http.StatusInternalServerError)
			return
		}
		var b bytes.Buffer
		head := func(name, kind, help string) {
			fmt.Fprintf(&b, "# HELP %s %s\n# TYPE %s %s\n", name, help, name, kind)
		}

		head("waypoint_jobs", "gauge", "Jobs in the database by status.")
		for _, st := range []string{"queued", "running", "waiting", "succeeded", "dead"} {
			fmt.Fprintf(&b, "waypoint_jobs{status=%q} %d\n", st, s.Counts[st])
		}
		perQueue := func(name, help string, v func(queue.QueueStat) float64) {
			head(name, "gauge", help)
			for _, qs := range s.Queues {
				fmt.Fprintf(&b, "%s{queue=\"%s\"} %g\n", name, label.Replace(qs.Name), v(qs))
			}
		}
		perQueue("waypoint_queue_depth", "Queued jobs, including delayed ones.", func(s queue.QueueStat) float64 { return float64(s.Depth) })
		perQueue("waypoint_queue_running", "Running jobs.", func(s queue.QueueStat) float64 { return float64(s.Running) })
		perQueue("waypoint_queue_oldest_ready_seconds", "Age of the oldest job that could run now.", func(s queue.QueueStat) float64 { return s.OldestReadySeconds })

		head("waypoint_attempts_total", "counter", "Finished attempts in this process by outcome.")
		for _, o := range []struct {
			name string
			n    int64
		}{
			{"succeeded", m.Succeeded.Load()}, {"failed", m.Failed.Load()}, {"paused", m.Paused.Load()},
			{"lease_lost", m.LeaseLost.Load()}, {"record_error", m.RecordErrors.Load()},
		} {
			fmt.Fprintf(&b, "waypoint_attempts_total{outcome=%q} %d\n", o.name, o.n)
		}
		head("waypoint_claim_errors_total", "counter", "Claims that returned an error.")
		fmt.Fprintf(&b, "waypoint_claim_errors_total %d\n", m.ClaimErrors.Load())

		ran, replayed := q.StepCounts()
		head("waypoint_steps_total", "counter", "Step calls that ran, or were replayed from a saved result.")
		fmt.Fprintf(&b, "waypoint_steps_total{result=\"ran\"} %d\nwaypoint_steps_total{result=\"replayed\"} %d\n", ran, replayed)

		head("waypoint_attempt_duration_seconds", "histogram", "Handler run time per attempt.")
		cum, sum := m.Durations()
		for i, le := range worker.DurationBuckets {
			fmt.Fprintf(&b, "waypoint_attempt_duration_seconds_bucket{le=\"%g\"} %d\n", le, cum[i])
		}
		total := cum[len(cum)-1]
		fmt.Fprintf(&b, "waypoint_attempt_duration_seconds_bucket{le=\"+Inf\"} %d\nwaypoint_attempt_duration_seconds_sum %g\nwaypoint_attempt_duration_seconds_count %d\n", total, sum, total)

		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		_, _ = w.Write(b.Bytes())
	}
}
