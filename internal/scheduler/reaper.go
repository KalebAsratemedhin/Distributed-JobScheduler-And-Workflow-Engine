package scheduler

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/store"
)

// ReaperStore is the part of *store.Store the reaper uses.
type ReaperStore interface {
	ReapExpiredLeases(ctx context.Context, f store.Fence, limit int) ([]store.Reaped, error)
	ReapTimedOut(ctx context.Context, f store.Fence, grace time.Duration, limit int) ([]store.Reaped, error)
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
	// Metrics receives reap counters. nil: kept unexported.
	Metrics *Metrics
}

// Reaper periodically takes back tasks whose worker is gone (expired
// lease, T7) or stuck (execution timeout far exceeded, T8).
//
// Every reap is a conditional transition re-checked under locks, so
// running more than one reaper would be safe (just wasteful). It is leader
// work anyway, because the design keeps all recovery work in one place:
// every reap runs in a transaction fenced by the current term, so a stale
// leader's reaper writes nothing.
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
	if cfg.Metrics == nil {
		cfg.Metrics = NewMetrics(nil)
	}
	return &Reaper{store: s, cfg: cfg, log: log}
}

// Run sweeps immediately and then every Interval until ctx is cancelled.
// It is meant to run for one leadership term, with ctx the term's
// leadership context and f its fence.
//
// Sweep errors are logged, not returned: the next sweep tries again, and
// the scan is naturally idempotent. That includes ErrNotLeader: the term is
// over by the database's account, the elector will cancel ctx shortly, and
// until then every sweep is fenced out and writes nothing.
func (r *Reaper) Run(ctx context.Context, f store.Fence) error {
	ticker := time.NewTicker(r.cfg.Interval)
	defer ticker.Stop()
	for {
		r.Sweep(ctx, f)
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}

// Sweep runs one pass of both reapers under fence f and returns how many
// tasks it took back.
func (r *Reaper) Sweep(ctx context.Context, f store.Fence) int {
	log := r.log.With("epoch", f.Epoch)
	n := r.drain(ctx, log, "lease expiry", func(ctx context.Context) ([]store.Reaped, error) {
		return r.store.ReapExpiredLeases(ctx, f, r.cfg.BatchSize)
	})
	n += r.drain(ctx, log, "timeout backstop", func(ctx context.Context) ([]store.Reaped, error) {
		return r.store.ReapTimedOut(ctx, f, r.cfg.TimeoutGrace, r.cfg.BatchSize)
	})
	return n
}

// drain repeats reap while it returns full batches.
func (r *Reaper) drain(ctx context.Context, log *slog.Logger, what string, reap func(context.Context) ([]store.Reaped, error)) int {
	total := 0
	for ctx.Err() == nil {
		reaped, err := reap(ctx)
		for _, t := range reaped {
			logReaped(log, t)
			r.cfg.Metrics.reapedTask(t)
		}
		total += len(reaped)
		if err != nil {
			switch {
			case ctx.Err() != nil:
			case errors.Is(err, store.ErrNotLeader):
				r.cfg.Metrics.fenceError(err)
				log.Warn("reaper fenced out: no longer leader", "sweep", what, "error", err)
			default:
				log.Error("reaper sweep failed", "sweep", what, "error", err)
			}
			break
		}
		if len(reaped) < r.cfg.BatchSize {
			break
		}
	}
	return total
}

func logReaped(log *slog.Logger, t store.Reaped) {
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
	log.Warn("reaped task", attrs...)
}
