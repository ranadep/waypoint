package worker_test

import (
	"context"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"os"
	"os/exec"
	"os/signal"
	"syscall"
	"testing"
	"time"

	"waypoint/internal/db"
	"waypoint/internal/queue"
	"waypoint/internal/worker"
)

const (
	childEnv  = "WAYPOINT_CHAOS_CHILD"
	chaosJobs = 150
	stepCount = 3
	lease     = time.Second
)

// TestMain doubles as the worker process: the chaos test re-executes this
// binary so it can SIGKILL a real process, which no in-process cancel can imitate.
func TestMain(m *testing.M) {
	if os.Getenv(childEnv) != "" {
		runChild()
		return
	}
	os.Exit(m.Run())
}

func runChild() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM)
	defer stop()
	pool, err := db.Open(ctx, os.Getenv("DATABASE_URL"))
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	q := queue.New(pool)
	h := func(ctx context.Context, q *queue.Queue, j *queue.Job) error {
		for i := 1; i <= stepCount; i++ {
			_, err := q.Step(ctx, j, fmt.Sprintf("step-%d", i), func(ctx context.Context) (any, error) {
				// Recorded before the "work", so a kill mid-step still counts as an execution.
				if _, err := pool.Exec(ctx, `INSERT INTO chaos_effects (job_id, step) VALUES ($1, $2)`, j.ID, i); err != nil {
					return nil, err
				}
				time.Sleep(time.Duration(50+rand.IntN(100)) * time.Millisecond)
				return map[string]int{"step": i}, nil
			})
			if err != nil {
				return err
			}
		}
		return nil
	}
	(&worker.Pool{
		Q: q, Queue: "default", Concurrency: 4, Lease: lease, Poll: 50 * time.Millisecond,
		Handlers: map[string]worker.Handler{"chaos": h},
		Log:      slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError})),
	}).Run(ctx)
}

// TestChaosKillWorkersUnderLoad SIGKILLs worker processes at random while they
// drain a queue and asserts no job is lost or left half-done. Delivery is
// at-least-once, so the test also reports how many steps ran twice; it does
// not pretend that number is zero.
func TestChaosKillWorkersUnderLoad(t *testing.T) {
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
	if _, err := pool.Exec(ctx, `
		CREATE TABLE IF NOT EXISTS chaos_effects (job_id BIGINT, step INT);
		TRUNCATE jobs, steps, queues, schedules, chaos_effects`); err != nil {
		t.Fatal(err)
	}
	q := queue.New(pool)
	for range chaosJobs {
		// Every kill can cost an attempt, so give jobs room: this test is about
		// losing work, not about exhausting retries.
		if _, err := q.Enqueue(ctx, queue.NewJob{Kind: "chaos", MaxAttempts: 100}); err != nil {
			t.Fatal(err)
		}
	}

	var procs []*exec.Cmd
	start := func() {
		c := exec.Command(os.Args[0])
		c.Env = append(os.Environ(), childEnv+"=1")
		c.Stderr = os.Stderr
		if err := c.Start(); err != nil {
			t.Fatal(err)
		}
		procs = append(procs, c)
	}
	for range 3 {
		start()
	}
	defer func() {
		for _, c := range procs {
			_ = c.Process.Kill()
			_, _ = c.Process.Wait()
		}
	}()

	kills := 0
	deadline := time.Now().Add(90 * time.Second)
	for time.Now().Before(deadline) {
		var open int
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM jobs WHERE status NOT IN ('succeeded','dead')`).Scan(&open); err != nil {
			t.Fatal(err)
		}
		if open == 0 {
			break
		}
		time.Sleep(time.Duration(300+rand.IntN(500)) * time.Millisecond)
		i := rand.IntN(len(procs))
		_ = procs[i].Process.Kill() // SIGKILL: no cleanup, no goodbye
		_, _ = procs[i].Process.Wait()
		procs = append(procs[:i], procs[i+1:]...)
		kills++
		start()
	}

	var succeeded, dead, open, jobsWithAllSteps, executions, rerun int
	pool.QueryRow(ctx, `SELECT count(*) FILTER (WHERE status='succeeded'), count(*) FILTER (WHERE status='dead'),
		count(*) FILTER (WHERE status NOT IN ('succeeded','dead')) FROM jobs`).Scan(&succeeded, &dead, &open)
	pool.QueryRow(ctx, `SELECT count(*) FROM (SELECT job_id FROM steps GROUP BY job_id HAVING count(*) = $1) s`, stepCount).Scan(&jobsWithAllSteps)
	pool.QueryRow(ctx, `SELECT count(*), count(*) - count(DISTINCT (job_id, step)) FROM chaos_effects`).Scan(&executions, &rerun)
	t.Logf("%d kills; %d/%d jobs succeeded; %d step executions for %d distinct steps (%d re-run after a crash)",
		kills, succeeded, chaosJobs, executions, executions-rerun, rerun)

	if succeeded != chaosJobs || dead != 0 || open != 0 {
		t.Fatalf("lost work: succeeded=%d dead=%d unfinished=%d of %d", succeeded, dead, open, chaosJobs)
	}
	if jobsWithAllSteps != chaosJobs {
		t.Fatalf("only %d of %d jobs have all %d steps saved", jobsWithAllSteps, chaosJobs, stepCount)
	}
	if kills == 0 {
		t.Fatal("no worker was killed; the test proved nothing")
	}
}
