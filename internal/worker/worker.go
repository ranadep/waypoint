// Package worker runs handlers for claimed jobs, keeps their leases alive and
// reports success or failure back to the queue.
package worker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"waypoint/internal/queue"
)

// Handler runs one attempt of a job. Wrap expensive work in q.Step so a retry
// replays finished steps instead of redoing them. Return queue.ErrPaused as is
// when q.WaitSignal or q.FanOut returns it.
type Handler func(ctx context.Context, q *queue.Queue, j *queue.Job) error

type Pool struct {
	Q           *queue.Queue
	Queue       string
	Concurrency int
	Lease       time.Duration // heartbeat runs every Lease/3
	Poll        time.Duration // wait between claims when the queue is empty
	Handlers    map[string]Handler
	Log         *slog.Logger
	Metrics     Metrics
}

// Run blocks until ctx is cancelled, then stops claiming and waits for jobs
// already in progress to finish.
func (p *Pool) Run(ctx context.Context) {
	var wg sync.WaitGroup
	for range p.Concurrency {
		wg.Add(1)
		go func() {
			defer wg.Done()
			p.loop(ctx)
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		p.sweep(ctx)
	}()
	wg.Wait()
}

func (p *Pool) loop(ctx context.Context) {
	for ctx.Err() == nil {
		j, err := p.Q.Claim(ctx, p.Queue, p.Lease)
		if err != nil && ctx.Err() == nil {
			p.Metrics.ClaimErrors.Add(1)
			p.Log.Error("claim failed", "err", err)
		}
		if j == nil {
			sleep(ctx, p.Poll)
			continue
		}
		// Let an in-progress job finish on shutdown instead of abandoning it.
		p.process(context.WithoutCancel(ctx), j)
	}
}

func (p *Pool) process(ctx context.Context, j *queue.Job) {
	log := p.Log.With("job", j.ID, "kind", j.Kind, "attempt", j.Attempt)
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	// Heartbeat until the handler returns; cancel it if the lease is lost.
	hbDone := make(chan struct{})
	go func() {
		defer close(hbDone)
		t := time.NewTicker(p.Lease / 3)
		defer t.Stop()
		for {
			select {
			case <-runCtx.Done():
				return
			case <-t.C:
				if err := p.Q.Heartbeat(ctx, j, p.Lease); errors.Is(err, queue.ErrLeaseLost) {
					log.Warn("lease lost, stopping")
					cancel()
					return
				} else if err != nil {
					log.Error("heartbeat failed", "err", err)
				}
			}
		}
	}()

	start := time.Now()
	err := p.run(runCtx, j)
	p.Metrics.observe(time.Since(start))
	cancel()
	<-hbDone

	if errors.Is(err, queue.ErrPaused) {
		p.Metrics.Paused.Add(1)
		log.Info("paused, waiting")
		return
	}
	// Counted only once the database has accepted the result.
	if err == nil {
		if err = p.Q.Complete(ctx, j); err == nil {
			p.Metrics.Succeeded.Add(1)
			log.Info("succeeded")
		}
	} else {
		log.Warn("failed", "err", err)
		if err = p.Q.Fail(ctx, j, err); err == nil {
			p.Metrics.Failed.Add(1)
		}
	}
	if errors.Is(err, queue.ErrLeaseLost) {
		p.Metrics.LeaseLost.Add(1)
		log.Warn("result discarded, job was reclaimed")
	} else if err != nil {
		p.Metrics.RecordErrors.Add(1)
		log.Error("could not record result", "err", err)
	}
}

// run calls the handler and turns a panic into an ordinary failure.
func (p *Pool) run(ctx context.Context, j *queue.Job) (err error) {
	h, ok := p.Handlers[j.Kind]
	if !ok {
		return fmt.Errorf("no handler for kind %q", j.Kind)
	}
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("panic: %v", r)
		}
	}()
	return h(ctx, p.Q, j)
}

// sweep runs housekeeping every Lease/3, so cron fires at most that late.
// Every instance sweeps; each task is safe to run concurrently.
func (p *Pool) sweep(ctx context.Context) {
	for ctx.Err() == nil {
		if n, err := p.Q.BuryExpired(ctx); err != nil && ctx.Err() == nil {
			p.Log.Error("bury failed", "err", err)
		} else if n > 0 {
			p.Log.Warn("moved jobs to dead after final lease expired", "count", n)
		}
		// Normally a no-op: wakes happen inline. This catches ones lost to a crash.
		if n, err := p.Q.WakeReady(ctx); err != nil && ctx.Err() == nil {
			p.Log.Error("wake failed", "err", err)
		} else if n > 0 {
			p.Log.Warn("woke waiting jobs missed by the inline wake", "count", n)
		}
		if n, err := p.Q.FireDue(ctx); err != nil && ctx.Err() == nil {
			p.Log.Error("cron failed", "err", err)
		} else if n > 0 {
			p.Log.Info("cron enqueued jobs", "count", n)
		}
		sleep(ctx, p.Lease/3)
	}
}

func sleep(ctx context.Context, d time.Duration) {
	select {
	case <-ctx.Done():
	case <-time.After(d):
	}
}
