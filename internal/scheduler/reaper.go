package scheduler

import (
	"context"
	"log/slog"
	"time"

	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/store"
)

// ReaperStore is the part of *store.Store the reaper uses.
type ReaperStore interface {
	ReapExpiredLeases(ctx context.Context, limit int) ([]store.Reaped, error)
	ReapTimedOut(ctx context.Context, grace time.Duration, limit int) ([]store.Reaped, error)
}

var _ ReaperStore = (*store.Store)(nil)

// ReaperConfig tunes a Reaper.
type ReaperConfig struct {
	// Interval is the time between sweeps.
	Interval time.Duration
	// TimeoutGrace is how far past its execution timeout a RUNNING attempt
	// may go before the backstop fails it (T8). Use at least one lease
	// duration, so a worker that enforces the timeout itself always gets
	// to report first.
	TimeoutGrace time.Duration
	// BatchSize caps the tasks reaped per query. A sweep repeats full
	// batches until a short one, so a backlog drains within one sweep.
	BatchSize int
}

// Reaper periodically takes back tasks whose worker is gone (expired
// lease, T7) or stuck (execution timeout far exceeded, T8).
//
// Every reap is a conditional transition re-checked under locks, so
// running more than one reaper is safe (just wasteful). Phase 3 restricts
// it to the leader anyway, because the design keeps all recovery work in
// one place.
type Reaper struct {
	store ReaperStore
	cfg   ReaperConfig
	log   *slog.Logger
}

// NewReaper returns a Reaper. A BatchSize below 1 becomes 100.
func NewReaper(s ReaperStore, cfg ReaperConfig, log *slog.Logger) *Reaper {
	if cfg.BatchSize < 1 {
		cfg.BatchSize = 100
	}
	return &Reaper{store: s, cfg: cfg, log: log}
}

// Run sweeps immediately and then every Interval until ctx is cancelled.
// Sweep errors are logged, not returned: the next sweep tries again, and
// the scan is naturally idempotent.
func (r *Reaper) Run(ctx context.Context) error {
	ticker := time.NewTicker(r.cfg.Interval)
	defer ticker.Stop()
	for {
		r.Sweep(ctx)
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}

// Sweep runs one pass of both reapers and returns how many tasks it took
// back.
func (r *Reaper) Sweep(ctx context.Context) int {
	n := r.drain(ctx, "lease expiry", func(ctx context.Context) ([]store.Reaped, error) {
		return r.store.ReapExpiredLeases(ctx, r.cfg.BatchSize)
	})
	n += r.drain(ctx, "timeout backstop", func(ctx context.Context) ([]store.Reaped, error) {
		return r.store.ReapTimedOut(ctx, r.cfg.TimeoutGrace, r.cfg.BatchSize)
	})
	return n
}

// drain repeats reap while it returns full batches.
func (r *Reaper) drain(ctx context.Context, what string, reap func(context.Context) ([]store.Reaped, error)) int {
	total := 0
	for ctx.Err() == nil {
		reaped, err := reap(ctx)
		for _, t := range reaped {
			r.logReaped(t)
		}
		total += len(reaped)
		if err != nil {
			if ctx.Err() == nil {
				r.log.Error("reaper sweep failed", "sweep", what, "error", err)
			}
			break
		}
		if len(reaped) < r.cfg.BatchSize {
			break
		}
	}
	return total
}

func (r *Reaper) logReaped(t store.Reaped) {
	attrs := []any{
		"reason", t.Reason, "run_id", t.RunID, "task", t.Name, "task_id", t.TaskID,
		"attempt_id", t.AttemptID, "worker_id", t.WorkerID, "state", t.Outcome.State,
	}
	if !t.Outcome.RetryAt.IsZero() {
		attrs = append(attrs, "retry_at", t.Outcome.RetryAt)
	}
	if t.Outcome.Skipped > 0 {
		attrs = append(attrs, "skipped", t.Outcome.Skipped)
	}
	if t.Outcome.RunState != "" {
		attrs = append(attrs, "run_state", t.Outcome.RunState)
	}
	r.log.Warn("reaped task", attrs...)
}
