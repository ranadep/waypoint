package queue

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

// Cron is a 5-field cron expression (minute hour day-of-month month
// day-of-week) evaluated in UTC. Fields accept *, lists, ranges and steps
// (`*/15`, `1-5`, `0,30`, `9-17/2`); day-of-week 0 and 7 are Sunday.
// shortcut: no month/day names or @daily macros; add them if a user asks.
type Cron struct {
	min, hour, dom, month, dow uint64 // bit n set = value n matches
	domStar, dowStar           bool
}

func ParseCron(expr string) (*Cron, error) {
	f := strings.Fields(expr)
	if len(f) != 5 {
		return nil, fmt.Errorf("cron %q: want 5 fields, got %d", expr, len(f))
	}
	var c Cron
	var err error
	fields := []struct {
		bits   *uint64
		lo, hi int
	}{{&c.min, 0, 59}, {&c.hour, 0, 23}, {&c.dom, 1, 31}, {&c.month, 1, 12}, {&c.dow, 0, 7}}
	for i, fd := range fields {
		if *fd.bits, err = parseField(f[i], fd.lo, fd.hi); err != nil {
			return nil, fmt.Errorf("cron %q: %w", expr, err)
		}
	}
	if c.dow&(1<<7) != 0 {
		c.dow |= 1 // 7 is Sunday too
	}
	c.domStar, c.dowStar = strings.HasPrefix(f[2], "*"), strings.HasPrefix(f[4], "*")
	if c.Next(time.Now()).IsZero() {
		return nil, fmt.Errorf("cron %q: never matches", expr)
	}
	return &c, nil
}

func parseField(s string, lo, hi int) (uint64, error) {
	var bits uint64
	for part := range strings.SplitSeq(s, ",") {
		rng, stepStr, hasStep := strings.Cut(part, "/")
		step := 1
		if hasStep {
			n, err := strconv.Atoi(stepStr)
			if err != nil || n < 1 {
				return 0, fmt.Errorf("bad step in %q", part)
			}
			step = n
		}
		a, b := lo, hi
		if rng != "*" {
			as, bs, isRange := strings.Cut(rng, "-")
			var err error
			if a, err = strconv.Atoi(as); err != nil {
				return 0, fmt.Errorf("bad value in %q", part)
			}
			b = a
			if isRange {
				if b, err = strconv.Atoi(bs); err != nil {
					return 0, fmt.Errorf("bad range in %q", part)
				}
			} else if hasStep {
				b = hi // "5/15" means 5-max/15
			}
		}
		if a < lo || b > hi || a > b {
			return 0, fmt.Errorf("%q out of range %d-%d", part, lo, hi)
		}
		for v := a; v <= b; v += step {
			bits |= 1 << v
		}
	}
	return bits, nil
}

// Next returns the first matching minute strictly after t, or the zero time if
// none falls within 5 years (e.g. "0 0 30 2 *").
func (c *Cron) Next(t time.Time) time.Time {
	t = t.UTC().Truncate(time.Minute).Add(time.Minute)
	for limit := t.AddDate(5, 0, 0); t.Before(limit); {
		switch {
		case c.month&(1<<t.Month()) == 0:
			t = time.Date(t.Year(), t.Month()+1, 1, 0, 0, 0, 0, time.UTC)
		case !c.dayMatches(t):
			t = time.Date(t.Year(), t.Month(), t.Day()+1, 0, 0, 0, 0, time.UTC)
		case c.hour&(1<<t.Hour()) == 0:
			t = t.Truncate(time.Hour).Add(time.Hour)
		case c.min&(1<<t.Minute()) == 0:
			t = t.Add(time.Minute)
		default:
			return t
		}
	}
	return time.Time{}
}

// Standard cron: when both day fields are restricted, either may match.
func (c *Cron) dayMatches(t time.Time) bool {
	dom, dow := c.dom&(1<<t.Day()) != 0, c.dow&(1<<t.Weekday()) != 0
	if c.domStar || c.dowStar {
		return dom && dow
	}
	return dom || dow
}

// SetSchedule creates or replaces a schedule that enqueues job at every match
// of expr. An empty expr deletes the schedule.
func (q *Queue) SetSchedule(ctx context.Context, name, expr string, job NewJob) error {
	if expr == "" {
		_, err := q.pool.Exec(ctx, `DELETE FROM schedules WHERE name = $1`, name)
		return err
	}
	c, err := ParseCron(expr)
	if err != nil {
		return err
	}
	_, err = q.pool.Exec(ctx, `
		INSERT INTO schedules (name, cron, job, next_run_at) VALUES ($1, $2, $3, $4)
		ON CONFLICT (name) DO UPDATE SET cron = $2, job = $3, next_run_at = $4`,
		name, expr, job, c.Next(time.Now()))
	return err
}

// FireDue enqueues one job for every due schedule and moves each to its next
// run after now. Runs missed while every instance was down fire once, not
// once per miss.
func (q *Queue) FireDue(ctx context.Context) (int, error) {
	fired := 0
	for {
		ok, err := q.fireOne(ctx)
		if err != nil || !ok {
			return fired, err
		}
		fired++
	}
}

// fireOne locks one due schedule (SKIP LOCKED, so instances share the work),
// then enqueues its job and advances it in the same transaction: either both
// happen or neither, so a crash can neither skip nor repeat a run.
func (q *Queue) fireOne(ctx context.Context) (bool, error) {
	tx, err := q.pool.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer tx.Rollback(ctx)

	var name, expr string
	var job NewJob
	var now time.Time
	err = tx.QueryRow(ctx, `
		SELECT name, cron, job, now() FROM schedules WHERE next_run_at <= now()
		ORDER BY next_run_at FOR UPDATE SKIP LOCKED LIMIT 1`).Scan(&name, &expr, &job, &now)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	c, err := ParseCron(expr)
	if err != nil {
		return false, err
	}
	job.IdempotencyKey = "" // a template key would collapse every run into one job
	job.RunAt = nil         // a template run_at would hold every run until that time
	if _, err := enqueue(ctx, tx, job); err != nil {
		return false, err
	}
	if _, err := tx.Exec(ctx,
		`UPDATE schedules SET next_run_at = $2 WHERE name = $1`, name, c.Next(now)); err != nil {
		return false, err
	}
	return true, tx.Commit(ctx)
}
