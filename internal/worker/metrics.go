package worker

import (
	"sync/atomic"
	"time"
)

// DurationBuckets are the upper bounds, in seconds, of the attempt histogram.
// They reach minutes because agent steps are slow.
var DurationBuckets = [...]float64{0.1, 0.5, 1, 5, 10, 30, 60, 300}

// Metrics counts what this process's pool has done since it started. The zero
// value is ready to use.
type Metrics struct {
	// One per attempt, by how it ended.
	Succeeded, Failed, Paused, LeaseLost, RecordErrors atomic.Int64
	ClaimErrors                                        atomic.Int64

	// buckets[i] counts attempts in (bound i-1, bound i]; the last is overflow.
	buckets [len(DurationBuckets) + 1]atomic.Int64
	nanos   atomic.Int64
}

func (m *Metrics) observe(d time.Duration) {
	i := 0
	for i < len(DurationBuckets) && d.Seconds() > DurationBuckets[i] {
		i++
	}
	m.buckets[i].Add(1)
	m.nanos.Add(int64(d))
}

// Durations returns cumulative bucket counts (as Prometheus wants them, with
// the +Inf bucket last, which is also the total) and the summed seconds.
func (m *Metrics) Durations() (cumulative []int64, seconds float64) {
	var n int64
	for i := range m.buckets {
		n += m.buckets[i].Load()
		cumulative = append(cumulative, n)
	}
	return cumulative, time.Duration(m.nanos.Load()).Seconds()
}
