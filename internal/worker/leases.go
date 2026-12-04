package worker

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/store"
)

// Cancellation causes of a task's context. A handler can tell them apart
// with context.Cause(ctx); the executor uses them to pick the report.
var (
	// ErrLeaseLost: the worker no longer owns the task. A heartbeat came
	// back without it (the reaper took it back), or no heartbeat has
	// succeeded for a whole lease, so another worker may own it by now
	// (D9). The result is not reported: the new owner decides the task.
	ErrLeaseLost = errors.New("worker: task lease lost")

	// ErrShuttingDown: the worker is stopping and the shutdown grace period
	// ran out. The task is released (T9) without using an attempt.
	ErrShuttingDown = errors.New("worker: shutting down")
)

// inflight is one claimed task, from claim until its result is reported.
type inflight struct {
	lease  store.Lease
	log    *slog.Logger
	cancel context.CancelCauseFunc

	// The fields below are guarded by tracker.mu.

	// leaseBase is the local time at which the request behind the current
	// lease was *sent*: the claim, then each successful heartbeat. The
	// database set the expiry to its now() + Lease when it *received* that
	// request, which can't be earlier, so leaseBase + Lease is never later
	// than the real expiry (D9). time.Time carries a monotonic reading, so
	// wall-clock steps on this host don't affect it.
	leaseBase time.Time

	// finished: the handler returned and only the result report is left.
	// Heartbeats still renew the lease so a slow report doesn't lose it.
	finished bool

	// lost: cancelled with ErrLeaseLost; never renewed or counted again.
	lost bool
}

// tracker holds the in-flight tasks, keyed by attempt ID. The claim loop
// adds, task goroutines mark and remove, and the heartbeat loop renews and
// cancels.
type tracker struct {
	mu sync.Mutex
	m  map[uuid.UUID]*inflight
}

func newTracker() *tracker { return &tracker{m: map[uuid.UUID]*inflight{}} }

func (t *tracker) add(f *inflight) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.m[f.lease.AttemptID] = f
}

func (t *tracker) remove(attemptID uuid.UUID) {
	t.mu.Lock()
	defer t.mu.Unlock()
	delete(t.m, attemptID)
}

func (t *tracker) markFinished(attemptID uuid.UUID) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if f, ok := t.m[attemptID]; ok {
		f.finished = true
	}
}

func (t *tracker) len() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return len(t.m)
}

// leases returns the leases to renew: every in-flight task not already lost.
func (t *tracker) leases() []store.Lease {
	t.mu.Lock()
	defer t.mu.Unlock()
	out := make([]store.Lease, 0, len(t.m))
	for _, f := range t.m {
		if !f.lost {
			out = append(out, f.lease)
		}
	}
	return out
}

// earliestDeadline is the soonest local lease deadline (leaseBase + lease)
// among tasks not yet lost. ok is false when there are none.
func (t *tracker) earliestDeadline(lease time.Duration) (d time.Time, ok bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, f := range t.m {
		if f.lost {
			continue
		}
		if dl := f.leaseBase.Add(lease); !ok || dl.Before(d) {
			d, ok = dl, true
		}
	}
	return d, ok
}

// renewed applies a successful heartbeat sent at sent: leases it renewed
// move their base to sent, the others are marked lost and returned.
//
// A task whose handler already finished is not marked lost: it is in the
// middle of its result report, and a lease missing from the heartbeat
// usually means that report just committed. The report itself learns
// whether it still owned the task.
func (t *tracker) renewed(asked []store.Lease, renewed []uuid.UUID, sent time.Time) []*inflight {
	ok := make(map[uuid.UUID]bool, len(renewed))
	for _, id := range renewed {
		ok[id] = true
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	var lost []*inflight
	for _, l := range asked {
		f, present := t.m[l.AttemptID]
		if !present || f.lost {
			continue
		}
		switch {
		case ok[l.AttemptID]:
			f.leaseBase = sent
		case !f.finished:
			f.lost = true
			lost = append(lost, f)
		}
	}
	return lost
}

// expired marks lost the tasks whose local lease deadline has passed (D9),
// split into those whose handler is still running and those already
// reporting (cancelled too, so their report retries stop).
func (t *tracker) expired(now time.Time, lease time.Duration) (running, reporting []*inflight) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, f := range t.m {
		if f.lost || now.Sub(f.leaseBase) < lease {
			continue
		}
		f.lost = true
		if f.finished {
			reporting = append(reporting, f)
		} else {
			running = append(running, f)
		}
	}
	return running, reporting
}

// heartbeatLoop renews the leases of all in-flight tasks every
// HeartbeatInterval, in one statement (T3), and enforces each task's local
// lease deadline (D9). It wakes at whichever comes first, the next
// heartbeat or the earliest deadline, so a deadline is enforced on time
// even while heartbeats are failing.
func (e *Executor) heartbeatLoop(ctx context.Context) {
	next := time.Now().Add(e.cfg.HeartbeatInterval)
	timer := time.NewTimer(e.cfg.HeartbeatInterval)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		}
		if now := time.Now(); !now.Before(next) {
			next = now.Add(e.cfg.HeartbeatInterval)
			e.heartbeat(ctx)
		}
		e.enforceDeadlines()

		wake := next
		if d, ok := e.inflight.earliestDeadline(e.cfg.Lease); ok && d.Before(wake) {
			wake = d
		}
		timer.Reset(max(time.Until(wake), time.Millisecond))
	}
}

// heartbeat sends one renewal for every in-flight task and cancels the ones
// the database didn't renew.
func (e *Executor) heartbeat(ctx context.Context) {
	leases := e.inflight.leases()
	if len(leases) == 0 {
		return
	}
	// A hung database call must not hold up deadline enforcement: give up
	// by the earliest deadline, and after one interval at most.
	timeout := e.cfg.HeartbeatInterval
	if d, ok := e.inflight.earliestDeadline(e.cfg.Lease); ok {
		timeout = min(timeout, time.Until(d))
	}
	if timeout <= 0 {
		return
	}

	sent := time.Now() // before the request: see inflight.leaseBase
	hctx, cancel := context.WithTimeout(ctx, timeout)
	renewed, err := e.store.Heartbeat(hctx, e.cfg.WorkerID, leases, e.cfg.Lease)
	cancel()
	if err != nil {
		if ctx.Err() != nil {
			return
		}
		e.stats.heartbeatFailures.Add(1)
		e.cfg.Metrics.hbFailures.Inc()
		e.log.Warn("heartbeat failed; leases not renewed", "tasks", len(leases), "error", err)
		return
	}

	for _, f := range e.inflight.renewed(leases, renewed, sent) {
		e.stats.leasesLost.Add(1)
		e.cfg.Metrics.leasesLost.Inc()
		f.log.Warn("lease lost: the task was taken back from this worker; cancelling it")
		f.cancel(ErrLeaseLost)
	}
}

// enforceDeadlines cancels every task that has gone a whole lease without
// a successful heartbeat. The database may still consider it ours, but we
// can't know, and by the time we could, another worker may have claimed it.
func (e *Executor) enforceDeadlines() {
	running, reporting := e.inflight.expired(time.Now(), e.cfg.Lease)
	for _, f := range running {
		e.stats.leasesLost.Add(1)
		e.cfg.Metrics.leasesLost.Inc()
		f.log.Warn("no successful heartbeat for a whole lease; assuming the lease is lost and cancelling the task",
			"lease", e.cfg.Lease)
		f.cancel(ErrLeaseLost)
	}
	for _, f := range reporting {
		f.log.Warn("no successful heartbeat for a whole lease; giving up on reporting the result", "lease", e.cfg.Lease)
		f.cancel(ErrLeaseLost)
	}
}
