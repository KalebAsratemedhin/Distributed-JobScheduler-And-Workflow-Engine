package observability

import (
	"context"
	"log/slog"
	"time"

	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/store"
)

// PresenceStore is the part of *store.Store ReportPresence uses.
type PresenceStore interface {
	TouchNode(ctx context.Context, p store.NodePresence) error
	StopNode(ctx context.Context, id string) error
}

var _ PresenceStore = (*store.Store)(nil)

// ReportPresence upserts this process's nodes row every interval until ctx
// is cancelled, then marks it stopped. snapshot is called each time, so
// in-flight counts stay current. It feeds the dashboard's cluster view
// only: a failed update is logged at debug and retried next interval.
//
// Cancel ctx after the process's real work has stopped (a worker's drain
// included), so the cluster view shows it alive until then.
func ReportPresence(ctx context.Context, s PresenceStore, interval time.Duration, snapshot func() store.NodePresence, log *slog.Logger) {
	id := snapshot().ID
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		tctx, cancel := context.WithTimeout(ctx, interval)
		if err := s.TouchNode(tctx, snapshot()); err != nil && ctx.Err() == nil {
			log.Debug("presence update failed", "error", err)
		}
		cancel()
		select {
		case <-ctx.Done():
			sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
			defer cancel()
			if err := s.StopNode(sctx, id); err != nil {
				log.Debug("presence stop failed", "error", err)
			}
			return
		case <-t.C:
		}
	}
}
