package scheduler

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/store"
)

// SchedulerLease is the leader_lease name the scheduler replicas elect under.
const SchedulerLease = "scheduler"

// Causes of a leadership context's cancellation, read with context.Cause.
var (
	// ErrLeadershipLost: a renewal found the term over (another node took
	// over after our lease expired).
	ErrLeadershipLost = errors.New("scheduler: leadership lost")

	// ErrLeaseExpired: no renewal succeeded for a whole lease, so another
	// node may already be leader. We step down without waiting to hear it
	// from the database (which may be unreachable).
	ErrLeaseExpired = errors.New("scheduler: leadership lease expired locally")

	// ErrResigned: Run's context was cancelled (shutdown).
	ErrResigned = errors.New("scheduler: resigned")
)

// resignTimeout bounds the resign call made during shutdown.
const resignTimeout = 5 * time.Second

// ElectorStore is the part of *store.Store the elector uses.
type ElectorStore interface {
	AcquireLeadership(ctx context.Context, name, holder string, lease time.Duration) (int64, bool, error)
	RenewLeadership(ctx context.Context, name, holder string, epoch int64, lease time.Duration) error
	ResignLeadership(ctx context.Context, name, holder string, epoch int64) error
}

var _ ElectorStore = (*store.Store)(nil)

// ElectorConfig tunes an Elector.
type ElectorConfig struct {
	// Name is the leader_lease row, normally SchedulerLease.
	Name string
	// NodeID is this process's holder ID. It must be unique per process.
	NodeID string
	// Lease is how long an acquire or renewal holds leadership.
	Lease time.Duration
	// RenewInterval is the time between renewals while leader. Use about
	// Lease/3, so two renewals can fail before the lease runs out.
	RenewInterval time.Duration
	// RetryInterval is how often a standby tries to acquire, and how soon a
	// leader retries a renewal that failed with a database error.
	// Zero means RenewInterval.
	RetryInterval time.Duration
	// Metrics receives is_leader, leader_epoch and term counters. nil:
	// kept unexported.
	Metrics *Metrics
}

// Elector runs leader election for one process (design-plan §4.6).
//
// Run loops between two states:
//
//   - standby: try to acquire every RetryInterval.
//   - leader of epoch N: renew every RenewInterval, and run the OnElected
//     callback with a leadership context. That context is cancelled the
//     moment leadership ends: a renewal is rejected (ErrLeadershipLost),
//     no renewal succeeded for a whole lease (ErrLeaseExpired), or Run is
//     stopping (ErrResigned). Run waits for the callback to return before
//     it tries to acquire again, so two terms never overlap in one
//     process.
//
// The local lease deadline is "time the last successful acquire/renew was
// sent + Lease". The database set the expiry from its own now() when the
// statement ran, which can't be earlier, so we always step down no later
// than the database thinks the lease ends (the same argument as the
// worker's D9). The deadline is enforced by a timer, independently of the
// renew loop, so a renewal hanging on a dead connection can't keep us
// leader past it.
//
// The local deadline is only the first line of defence: a process that is
// paused (GC, SIGSTOP, VM migration) can't run timers at all. Safety comes
// from fencing: every leader write must verify the epoch inside its own
// transaction (Step 3.2).
type Elector struct {
	store     ElectorStore
	cfg       ElectorConfig
	onElected func(ctx context.Context, epoch int64)
	log       *slog.Logger

	mu    sync.Mutex
	epoch int64 // current term's epoch; 0 when not leader
}

// NewElector returns an Elector. onElected runs once per term, in its own
// goroutine, with a context cancelled when the term ends; it must return
// promptly after that. It may be nil.
func NewElector(s ElectorStore, cfg ElectorConfig, onElected func(ctx context.Context, epoch int64), log *slog.Logger) *Elector {
	if cfg.RetryInterval <= 0 {
		cfg.RetryInterval = cfg.RenewInterval
	}
	if onElected == nil {
		onElected = func(context.Context, int64) {}
	}
	if cfg.Metrics == nil {
		cfg.Metrics = NewMetrics(nil)
	}
	return &Elector{
		store:     s,
		cfg:       cfg,
		onElected: onElected,
		log:       log.With("lease", cfg.Name),
	}
}

// Leader reports whether this process currently believes it is the leader,
// and of which epoch. It is a snapshot for status reporting (logs,
// /cluster, metrics): never use it to decide whether a write is allowed.
func (e *Elector) Leader() (epoch int64, ok bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.epoch, e.epoch != 0
}

func (e *Elector) setEpoch(epoch int64) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.epoch = epoch
}

// Run campaigns until ctx is cancelled. If it is leader then, it ends the
// term (cancelling the callback and waiting for it) and resigns, so a
// standby takes over without waiting for the lease to expire.
func (e *Elector) Run(ctx context.Context) error {
	for {
		sent := time.Now()
		epoch, ok, err := e.store.AcquireLeadership(ctx, e.cfg.Name, e.cfg.NodeID, e.cfg.Lease)
		switch {
		case err != nil:
			if ctx.Err() == nil {
				e.log.Warn("leadership acquire failed", "error", err)
			}
		case ok:
			e.lead(ctx, epoch, sent)
		}
		if ctx.Err() != nil {
			return nil
		}
		if !sleep(ctx, e.cfg.RetryInterval) {
			return nil
		}
	}
}

// lead holds term epoch (acquired by a request sent at sent) until it ends,
// and returns once the callback has returned.
func (e *Elector) lead(ctx context.Context, epoch int64, sent time.Time) {
	log := e.log.With("epoch", epoch)
	leaderCtx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)

	// The local lease deadline, enforced on its own timer.
	expiry := time.AfterFunc(time.Until(sent.Add(e.cfg.Lease)), func() { cancel(ErrLeaseExpired) })
	defer expiry.Stop()

	e.setEpoch(epoch)
	e.cfg.Metrics.elected(epoch)
	log.Info("became leader")

	done := make(chan struct{})
	go func() {
		defer close(done)
		e.onElected(leaderCtx, epoch)
	}()

	e.renewLoop(leaderCtx, cancel, expiry, epoch, log)

	// leaderCtx is done here. Mark ourselves standby before anything else,
	// so Leader() never reports a term that has ended, then let the
	// callback finish.
	e.setEpoch(0)
	cause := context.Cause(leaderCtx)
	if errors.Is(cause, context.Canceled) && ctx.Err() != nil {
		cause = ErrResigned
	}
	e.cfg.Metrics.termEnded(cause)
	<-done
	log.Warn("lost leadership", "reason", cause)

	if errors.Is(cause, ErrResigned) {
		e.resign(ctx, epoch, log)
	}
}

// renewLoop renews term epoch every RenewInterval until leaderCtx is done.
// It returns when the term is over; the caller reads the reason from
// context.Cause(leaderCtx).
func (e *Elector) renewLoop(leaderCtx context.Context, cancel context.CancelCauseFunc, expiry *time.Timer, epoch int64, log *slog.Logger) {
	wait := e.cfg.RenewInterval
	for sleep(leaderCtx, wait) {
		sent := time.Now()
		// leaderCtx carries no deadline of its own, but the expiry timer
		// cancels it at the local deadline, which also aborts a renewal
		// stuck on the network.
		err := e.store.RenewLeadership(leaderCtx, e.cfg.Name, e.cfg.NodeID, epoch, e.cfg.Lease)
		switch {
		case err == nil:
			// Stop reports false if the deadline already fired: the
			// renewal came back too late to count, and leaderCtx is done.
			if !expiry.Stop() {
				return
			}
			expiry.Reset(time.Until(sent.Add(e.cfg.Lease)))
			wait = e.cfg.RenewInterval
		case errors.Is(err, store.ErrLostOwnership):
			cancel(ErrLeadershipLost)
			return
		default:
			if leaderCtx.Err() != nil {
				return
			}
			// A database error: we may or may not still hold the lease.
			// Keep trying until the local deadline decides for us.
			log.Warn("leadership renew failed", "error", err)
			wait = e.cfg.RetryInterval
		}
	}
}

// resign gives the lease up early on shutdown. Failing is harmless: the
// lease then just runs out.
func (e *Elector) resign(ctx context.Context, epoch int64, log *slog.Logger) {
	rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), resignTimeout)
	defer cancel()
	if err := e.store.ResignLeadership(rctx, e.cfg.Name, e.cfg.NodeID, epoch); err != nil {
		log.Warn("leadership resign failed", "error", err)
		return
	}
	log.Info("resigned leadership")
}

// sleep waits d, returning false if ctx is done first.
func sleep(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}
