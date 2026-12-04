package scheduler

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/google/uuid"

	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/schedule"
	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/store"
)

// FirerStore is the part of *store.Store the firer uses.
type FirerStore interface {
	DueSchedules(ctx context.Context, limit int) ([]uuid.UUID, error)
	FireSchedule(ctx context.Context, f store.Fence, id uuid.UUID, lim schedule.Limits) (store.FireResult, error)
}

var _ FirerStore = (*store.Store)(nil)

// FirerConfig tunes a Firer.
type FirerConfig struct {
	// Interval is the time between ticks. It bounds how late an on-time
	// fire can be (plus however long the tick takes).
	Interval time.Duration
	// Limits are passed to schedule.Due. Zero value: schedule.DefaultLimits.
	Limits schedule.Limits
	// BatchSize caps the schedules looked at per DueSchedules query.
	// Below 1: 100.
	BatchSize int
	// Metrics receives fire counters. nil: kept unexported.
	Metrics *Metrics
}

// maxRoundsPerSchedule bounds how many capped batches one schedule may fire
// in a single tick, so a schedule with a huge backlog doesn't starve the
// others. Whatever is left is still due on the next tick.
const maxRoundsPerSchedule = 10

// Firer fires cron schedules (design-plan §4.13). It is leader work: every
// fire runs in a transaction fenced by the current term.
type Firer struct {
	store FirerStore
	cfg   FirerConfig
	log   *slog.Logger
}

// NewFirer returns a Firer.
func NewFirer(s FirerStore, cfg FirerConfig, log *slog.Logger) *Firer {
	if cfg.Limits == (schedule.Limits{}) {
		cfg.Limits = schedule.DefaultLimits
	}
	if cfg.BatchSize < 1 {
		cfg.BatchSize = 100
	}
	if cfg.Metrics == nil {
		cfg.Metrics = NewMetrics(nil)
	}
	return &Firer{store: s, cfg: cfg, log: log}
}

// Run ticks immediately and then every Interval until ctx is cancelled.
// Like Reaper.Run, it is meant to run for one term, with ctx the term's
// leadership context and f its fence.
func (fr *Firer) Run(ctx context.Context, f store.Fence) error {
	ticker := time.NewTicker(fr.cfg.Interval)
	defer ticker.Stop()
	for {
		fr.Tick(ctx, f)
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}

// Tick fires every due schedule once (more, for a schedule with a backlog)
// and returns how many runs it started.
func (fr *Firer) Tick(ctx context.Context, f store.Fence) int {
	ids, err := fr.store.DueSchedules(ctx, fr.cfg.BatchSize)
	if err != nil {
		if ctx.Err() == nil {
			fr.log.Error("cron: listing due schedules failed", "error", err)
		}
		return 0
	}
	fired := 0
	for _, id := range ids {
		n, err := fr.fire(ctx, f, id)
		fired += n
		if ctx.Err() != nil {
			return fired
		}
		if errors.Is(err, store.ErrNotLeader) {
			fr.cfg.Metrics.fenceError(err)
			// The term is over: every other schedule would be fenced out
			// the same way.
			fr.log.Warn("cron fenced out: no longer leader", "error", err)
			return fired
		}
	}
	return fired
}

// fire fires one schedule, repeating while it reports More, up to
// maxRoundsPerSchedule.
func (fr *Firer) fire(ctx context.Context, f store.Fence, id uuid.UUID) (int, error) {
	fired := 0
	for range maxRoundsPerSchedule {
		res, err := fr.store.FireSchedule(ctx, f, id, fr.cfg.Limits)
		if err != nil {
			if ctx.Err() == nil && !errors.Is(err, store.ErrNotLeader) {
				fr.log.Error("cron: firing schedule failed", "schedule_id", id, "error", err)
			}
			return fired, err
		}
		fr.logResult(res, f.Epoch)
		fr.cfg.Metrics.fired(res)
		fired += len(res.Fired)
		if !res.More {
			break
		}
	}
	return fired, nil
}

func (fr *Firer) logResult(res store.FireResult, epoch int64) {
	for _, fire := range res.Fired {
		fr.log.Info("schedule fired", "schedule", res.Name, "scheduled_for", fire.ScheduledFor,
			"run_id", fire.RunID, "epoch", epoch)
	}
	if res.Skipped > 0 {
		fr.log.Warn("schedule skipped missed fires (catch-up policy)", "schedule", res.Name, "skipped", res.Skipped)
	}
	if res.Duplicates > 0 {
		// Fencing and last_fired_for should make this impossible; the
		// primary key caught it. Worth an alert.
		fr.log.Error("schedule fire already recorded: duplicate prevented by schedule_fires key",
			"schedule", res.Name, "duplicates", res.Duplicates)
	}
}
