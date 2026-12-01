// Package schedule decides when a cron schedule fires (design-plan §4.13).
//
// It is pure: no database, no clock. The scheduler's leader loop passes in
// the schedule's last_fired_for and the database's now(), and gets back the
// logical fire times to create runs for. Everything about catch-up after an
// outage lives here, where it can be unit tested exhaustively.
//
// Cron parsing is robfig/cron's: parsing cron isn't the interesting part.
package schedule

import (
	"errors"
	"fmt"
	"time"

	"github.com/robfig/cron/v3"
)

// parser accepts:
//
//   - standard 5-field cron: "0 9 * * 1-5"
//   - an optional leading seconds field: "*/5 * * * * *"
//   - descriptors: "@hourly", "@daily", "@every 10s"
//   - a time zone prefix: "CRON_TZ=Europe/Berlin 0 9 * * *"
//
// Without a prefix, expressions are evaluated in UTC (the times passed in
// are converted to UTC first), so DST never applies unless asked for.
var parser = cron.NewParser(
	cron.SecondOptional | cron.Minute | cron.Hour | cron.Dom | cron.Month | cron.Dow | cron.Descriptor,
)

// Cron is a parsed cron expression.
type Cron struct {
	expr  string
	sched cron.Schedule
}

// Parse parses expr. It rejects expressions that can never fire (e.g.
// "0 0 30 2 *", February 30th), because a schedule that never fires is
// almost certainly a typo the user wants to hear about.
func Parse(expr string) (Cron, error) {
	if expr == "" {
		return Cron{}, errors.New("cron expression is empty")
	}
	s, err := parser.Parse(expr)
	if err != nil {
		return Cron{}, fmt.Errorf("invalid cron expression %q: %w", expr, err)
	}
	c := Cron{expr: expr, sched: s}
	// robfig gives up after searching five years ahead and returns the
	// zero time.
	if c.Next(time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)).IsZero() {
		return Cron{}, fmt.Errorf("cron expression %q never fires", expr)
	}
	return c, nil
}

// String returns the expression as written.
func (c Cron) String() string { return c.expr }

// Next returns the first fire time strictly after t, in UTC, or the zero
// time if there is none in the next five years.
func (c Cron) Next(t time.Time) time.Time {
	n := c.sched.Next(t.UTC())
	if n.IsZero() {
		return n
	}
	return n.UTC()
}

// CatchUp says what to do with fire times that passed while no leader was
// firing them (an outage, a long failover). Time spent disabled is not
// caught up: re-enabling a schedule restarts it from the present (see
// store.SetScheduleEnabled).
type CatchUp string

const (
	// CatchUpAll fires every missed time, oldest first (Airflow's
	// "catchup"). For jobs where each period matters: daily billing, a
	// report per hour.
	CatchUpAll CatchUp = "all"

	// CatchUpLatest fires only the most recent missed time. For jobs where
	// only the current state matters: "sync the cache", "refresh the
	// dashboard". Running it ten times in a row after an outage is waste.
	CatchUpLatest CatchUp = "latest"

	// CatchUpSkip fires only times that are at most Limits.Grace late and
	// drops the rest. For jobs that are pointless when late: "send the 9am
	// reminder" should not go out at 3pm.
	CatchUpSkip CatchUp = "skip"
)

// ParseCatchUp validates a policy name. "" means CatchUpAll, the only
// policy that never silently drops a fire.
func ParseCatchUp(s string) (CatchUp, error) {
	switch p := CatchUp(s); p {
	case "":
		return CatchUpAll, nil
	case CatchUpAll, CatchUpLatest, CatchUpSkip:
		return p, nil
	default:
		return "", fmt.Errorf("unknown catch-up policy %q (want all, latest or skip)", s)
	}
}

// Limits bound one call to Due.
type Limits struct {
	// Grace is how late a fire may be and still count as on time under
	// CatchUpSkip. Ignored by the other policies.
	Grace time.Duration

	// MaxFires caps the fire times returned. With CatchUpAll after a long
	// outage, the rest come out of later calls, a batch at a time, so one
	// fenced transaction never creates thousands of runs.
	MaxFires int

	// MaxScan caps how many fire times are examined. A schedule firing
	// every second that was down for a month has 2.6 million missed times;
	// scanning them all in one call would stall the leader loop. Progress is
	// kept in LastFiredFor, so the next call picks up where this one
	// stopped.
	MaxScan int
}

// DefaultLimits are the limits the scheduler uses.
var DefaultLimits = Limits{Grace: time.Minute, MaxFires: 100, MaxScan: 10_000}

// Plan is what Due decided.
type Plan struct {
	// Fire are the logical fire times to create runs for, oldest first.
	Fire []time.Time

	// Skipped counts due times deliberately not fired (by policy).
	Skipped int

	// LastFiredFor is the new value for schedules.last_fired_for: every
	// logical time up to and including it has been dealt with (fired, or
	// skipped by policy). It never moves backwards.
	LastFiredFor time.Time

	// Next is the first fire time after LastFiredFor (for
	// schedules.next_fire_at), or zero if the schedule will never fire
	// again. If Next <= now, more is due right away: a cap was hit.
	Next time.Time
}

// Due returns the fire times of c that fall in (lastFiredFor, now], as
// filtered by policy and capped by lim.
//
// The times are *logical* fire times computed from the cron grid, never
// now itself: the 09:00 fire is 09:00:00 whether the leader gets to it at
// 09:00:00.2 or (after a failover) at 09:00:41. That makes the fire time a
// stable identity, so (schedule_id, scheduled_for) can be a primary key that
// two leaders computing the same fire would collide on.
//
// lastFiredFor itself is never returned (it was dealt with already).
func Due(c Cron, lastFiredFor, now time.Time, policy CatchUp, lim Limits) Plan {
	if lim.MaxFires < 1 {
		lim.MaxFires = 1
	}
	if lim.MaxScan < 1 {
		lim.MaxScan = 1
	}
	now = now.UTC()

	var p Plan
	t := lastFiredFor.UTC() // the last time dealt with
	scanned := 0
	caughtUp := false // the scan reached a time after now
	for {
		n := c.Next(t)
		if n.IsZero() || n.After(now) {
			caughtUp = true
			break
		}
		if scanned == lim.MaxScan {
			break
		}
		switch policy {
		case CatchUpLatest:
			// Decided after the loop, once we know which time is last.
		case CatchUpSkip:
			if now.Sub(n) > lim.Grace {
				p.Skipped++
				break
			}
			fallthrough
		default: // CatchUpAll
			if len(p.Fire) == lim.MaxFires {
				// Leave n for the next call: t stays before it.
				p.LastFiredFor, p.Next = t, n
				return p
			}
			p.Fire = append(p.Fire, n)
		}
		t = n
		scanned++
	}

	if policy == CatchUpLatest {
		if caughtUp && scanned > 0 {
			// t is the newest due time: fire it, skip the rest.
			p.Fire = []time.Time{t}
			p.Skipped = scanned - 1
		} else {
			// Capped mid-backlog: t is not the newest due time, so the one
			// to fire is in a later chunk. Skip this whole chunk.
			p.Skipped = scanned
		}
	}
	p.LastFiredFor = t
	p.Next = c.Next(t)
	return p
}
