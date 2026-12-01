package scheduler

import (
	"context"
	"log/slog"
	"sync"

	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/outbox"
	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/store"
)

// LeaderWork is everything the leader does during one term: the reaper
// (T7/T8), the cron firer and the outbox relay. Its Run is the Elector's
// onElected callback.
//
// The relay is the one part that is *not* fenced, on purpose. A fenced
// transaction holds a shared lock on the lease row until it commits, and a
// relay transaction stays open while it waits on a webhook: fencing it would
// let a slow webhook hold off a leader takeover. It doesn't need fencing
// either: FOR UPDATE SKIP LOCKED keeps two relays off the same row, and
// even a double delivery is fine because consumers dedupe by event ID. It
// runs on the leader only so that one process does it, not for safety.
//
// There is no retry promotion here: the claim query picks up RETRY_WAIT
// tasks itself (D2), so workers keep making progress with no leader at all.
// Only recovery and cron wait for one.
type LeaderWork struct {
	// Name and Holder must match the Elector's ElectorConfig.Name and
	// NodeID: together with the epoch they form the fence.
	Name   string
	Holder string
	Reaper *Reaper
	Firer  *Firer
	Relay  *outbox.Relay // nil: no webhook configured
	Log    *slog.Logger
}

// Run does leader work for term epoch until ctx (the leadership context)
// is cancelled, and returns once all of it has stopped. The Elector waits
// for that before it campaigns again, so two terms never overlap in one
// process.
//
// Every write it makes is fenced by {Name, Holder, epoch}. That, not ctx,
// is what makes it safe: ctx is cancelled when this process notices the
// term ended, which may be late (a GC pause, a stopped VM). The fence is
// checked by the database inside each transaction, which can't be late.
func (w *LeaderWork) Run(ctx context.Context, epoch int64) {
	f := store.Fence{Name: w.Name, Holder: w.Holder, Epoch: epoch}
	w.Log.Info("leader work starting", "epoch", epoch)

	var wg sync.WaitGroup
	if w.Reaper != nil {
		wg.Go(func() { _ = w.Reaper.Run(ctx, f) })
	}
	if w.Firer != nil {
		wg.Go(func() { _ = w.Firer.Run(ctx, f) })
	}
	if w.Relay != nil {
		wg.Go(func() { _ = w.Relay.Run(ctx) })
	}
	wg.Wait()
	w.Log.Info("leader work stopped", "epoch", epoch)
}
