package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"runtime/debug"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"

	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/observability"
	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/retry"
	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/store"
	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/task"
)

// Store is the part of *store.Store the executor uses. An interface so the
// executor's error handling can be unit-tested with a fake.
type Store interface {
	Claim(ctx context.Context, workerID string, limit int, lease time.Duration) ([]store.ClaimedTask, error)
	Complete(ctx context.Context, taskID, attemptID uuid.UUID, output json.RawMessage) (store.Outcome, error)
	Fail(ctx context.Context, taskID, attemptID uuid.UUID, errText string, permanent bool) (store.Outcome, error)
	Release(ctx context.Context, taskID, attemptID uuid.UUID) error
	Heartbeat(ctx context.Context, workerID string, leases []store.Lease, lease time.Duration) ([]uuid.UUID, error)
}

var _ Store = (*store.Store)(nil)

// Config tunes an Executor.
type Config struct {
	// WorkerID is recorded on every claim (tasks.worker_id, task_attempts).
	WorkerID string
	// Concurrency is the maximum number of tasks running at once.
	Concurrency int
	// Lease is the lease length requested on claim.
	Lease time.Duration
	// PollInterval is how long to wait when nothing was claimable.
	PollInterval time.Duration
	// HeartbeatInterval is how often in-flight leases are renewed. Zero
	// means Lease/3, which tolerates two missed heartbeats.
	HeartbeatInterval time.Duration
	// ShutdownGrace is how long Run waits, once its context is cancelled,
	// for in-flight tasks to finish on their own before cancelling them
	// (they are then released, T9). Zero cancels them immediately.
	ShutdownGrace time.Duration
	// Metrics receives the executor's Prometheus metrics. nil: unexported
	// metrics are kept internally.
	Metrics *Metrics
}

// Stats are counters of the events worth alerting on. They are also
// exported as Prometheus metrics (Config.Metrics); Stats is the
// in-process view, for tests and the shutdown log line.
type Stats struct {
	// LeasesLost counts tasks cancelled because this worker lost their
	// lease: a heartbeat came back without them, or no heartbeat succeeded
	// for a whole lease (D9).
	LeasesLost int64
	// ZombieWritesRejected counts result reports rejected with
	// ErrLostOwnership: the attempt no longer owned its task.
	ZombieWritesRejected int64
	// HeartbeatFailures counts heartbeat calls that failed (DB errors).
	HeartbeatFailures int64
}

type counters struct {
	leasesLost, zombieWritesRejected, heartbeatFailures atomic.Int64
}

const (
	// reportTimeout bounds a result report, retries included. Reports use a
	// context that survives shutdown, so a task that finished during
	// shutdown still gets recorded.
	reportTimeout = 10 * time.Second

	// maxErrorText caps task_attempts.error_text. A panic stack or a huge
	// error message shouldn't bloat the table.
	maxErrorText = 8 << 10
)

// reportBackoff spaces out retries of a result report that failed with a
// transient (database) error.
var reportBackoff = retry.Policy{BaseDelay: 100 * time.Millisecond, MaxDelay: 2 * time.Second}

// Executor claims and runs tasks until its context is cancelled.
type Executor struct {
	store    Store
	reg      *task.Registry
	cfg      Config
	log      *slog.Logger
	inflight *tracker
	stats    counters
}

// New returns an Executor. Concurrency below 1 is treated as 1; a zero
// HeartbeatInterval as Lease/3.
func New(s Store, reg *task.Registry, cfg Config, log *slog.Logger) *Executor {
	cfg.Concurrency = max(cfg.Concurrency, 1)
	if cfg.HeartbeatInterval <= 0 {
		cfg.HeartbeatInterval = cfg.Lease / 3
	}
	cfg.ShutdownGrace = max(cfg.ShutdownGrace, 0)
	if cfg.Metrics == nil {
		cfg.Metrics = NewMetrics(nil)
	}
	cfg.Metrics.capacity.Set(float64(cfg.Concurrency))
	return &Executor{store: s, reg: reg, cfg: cfg, log: log, inflight: newTracker()}
}

// InFlight returns how many tasks the executor holds right now, from claim
// to result report.
func (e *Executor) InFlight() int { return e.inflight.len() }

// Concurrency returns the executor's concurrency limit.
func (e *Executor) Concurrency() int { return e.cfg.Concurrency }

// Stats returns a snapshot of the executor's counters.
func (e *Executor) Stats() Stats {
	return Stats{
		LeasesLost:           e.stats.leasesLost.Load(),
		ZombieWritesRejected: e.stats.zombieWritesRejected.Load(),
		HeartbeatFailures:    e.stats.heartbeatFailures.Load(),
	}
}

// Run claims and runs tasks until ctx is cancelled, then shuts down
// gracefully (§4.16):
//
//  1. stop claiming,
//  2. wait up to ShutdownGrace for in-flight tasks to finish and report,
//     still heartbeating so they keep their leases,
//  3. cancel the rest with ErrShuttingDown; they are released (T9).
//
// It returns once every task has stopped and been reported.
func (e *Executor) Run(ctx context.Context) error {
	// Task contexts derive from work, not ctx, so that cancelling ctx stops
	// the claim loop without stopping the tasks.
	work, cancelWork := context.WithCancelCause(context.WithoutCancel(ctx))
	defer cancelWork(nil)

	hbCtx, stopHeartbeats := context.WithCancel(context.WithoutCancel(ctx))
	hbDone := make(chan struct{})
	go func() {
		defer close(hbDone)
		e.heartbeatLoop(hbCtx)
	}()
	// Runs after drain: heartbeats continue until the last task is done.
	defer func() { stopHeartbeats(); <-hbDone }()

	var wg sync.WaitGroup
	e.claimLoop(ctx, work, &wg)
	e.drain(&wg, cancelWork)
	return nil
}

// claimLoop keeps up to Concurrency tasks running until ctx is cancelled.
func (e *Executor) claimLoop(ctx, work context.Context, wg *sync.WaitGroup) {
	// slots holds one token per running task; its free capacity is how many
	// tasks to claim next. freed wakes the loop when a task finishes while
	// all slots are busy.
	slots := make(chan struct{}, e.cfg.Concurrency)
	freed := make(chan struct{}, 1)

	for {
		free := cap(slots) - len(slots)
		if free == 0 {
			select {
			case <-ctx.Done():
				return
			case <-freed:
				continue
			}
		}

		// Never claim more than we can start right away: a claimed task
		// holds a lease, so an idle claim would block it for everyone.
		sent := time.Now() // the claim starts each lease: see inflight.leaseBase
		claimed, err := e.store.Claim(ctx, e.cfg.WorkerID, free, e.cfg.Lease)
		if err != nil {
			if ctx.Err() != nil {
				// A claim cut off by shutdown may still have committed. Those
				// tasks are RUNNING with nobody heartbeating them; the reaper
				// takes them back when the lease expires.
				return
			}
			e.log.Error("claim failed", "error", err)
		}
		for _, c := range claimed {
			slots <- struct{}{} // never blocks: we claimed at most free
			e.cfg.Metrics.claimed.WithLabelValues(c.Type).Inc()
			e.cfg.Metrics.queueWait.WithLabelValues(c.Type).Observe(c.QueueWait.Seconds())
			tctx, cancel := context.WithCancelCause(work)
			f := &inflight{
				lease: store.Lease{TaskID: c.ID, AttemptID: c.AttemptID},
				// The correlation fields (design-plan §4.17): grep any of
				// them to follow this attempt through worker and scheduler
				// (reaper) logs.
				log: e.log.With("run_id", c.RunID, "task", c.Name, "task_id", c.ID, "type", c.Type,
					"attempt", c.Attempt, "attempt_id", c.AttemptID, "worker_id", e.cfg.WorkerID),
				cancel:    cancel,
				leaseBase: sent,
			}
			e.inflight.add(f)
			e.cfg.Metrics.inFlight.Inc()
			wg.Go(func() {
				defer func() {
					e.inflight.remove(c.AttemptID)
					e.cfg.Metrics.inFlight.Dec()
					cancel(nil)
					<-slots
					select {
					case freed <- struct{}{}:
					default: // a wake-up is already pending
					}
				}()
				e.execute(tctx, c, f)
			})
		}

		// Got everything we asked for: there may be more, claim again now.
		// Otherwise the queue is drained (or the claim failed): wait.
		if err == nil && len(claimed) == free {
			continue
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(e.cfg.PollInterval):
		}
	}
}

// drain waits for in-flight tasks after the claim loop stopped: up to
// ShutdownGrace on their own, then by cancelling them.
func (e *Executor) drain(wg *sync.WaitGroup, cancelWork context.CancelCauseFunc) {
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()

	n := e.inflight.len()
	if n == 0 {
		<-done
		return
	}
	e.log.Info("shutting down: waiting for in-flight tasks", "tasks", n, "grace", e.cfg.ShutdownGrace)
	grace := time.NewTimer(e.cfg.ShutdownGrace)
	defer grace.Stop()
	select {
	case <-done:
		e.log.Info("in-flight tasks finished")
	case <-grace.C:
		e.log.Warn("shutdown grace period over: cancelling in-flight tasks", "tasks", e.inflight.len())
		cancelWork(ErrShuttingDown)
		<-done
	}
}

// execute runs one claimed task and reports its result. tctx is the task's
// own context: cancelled with ErrLeaseLost or ErrShuttingDown.
func (e *Executor) execute(tctx context.Context, c store.ClaimedTask, f *inflight) {
	log := f.log
	log.Info("task started")
	start := time.Now()

	out, err := e.invoke(tctx, c, log)
	elapsed := time.Since(start)
	e.inflight.markFinished(c.AttemptID)

	cause := context.Cause(tctx) // nil while tctx is live
	switch {
	case err == nil:
		// Report a success even if the lease looks lost: if nobody took
		// the task over, it is still ours and the work isn't wasted. If
		// someone did, the conditional update rejects it.
		o, rerr := e.report(tctx, func(rctx context.Context) (store.Outcome, error) {
			return e.store.Complete(rctx, c.ID, c.AttemptID, out)
		})
		e.logReport(log, "task succeeded", o, rerr, "elapsed", elapsed)
		e.record(c.Type, elapsed, o, rerr)

	case errors.Is(cause, ErrLeaseLost):
		// Another worker owns the task now, or may by the time a report
		// lands. Its fate is the reaper's and the new owner's to decide.
		log.Warn("task abandoned: lease lost", "elapsed", elapsed, "error", err)
		e.cfg.Metrics.attemptEnded(c.Type, statusLeaseLost, elapsed.Seconds())

	case errors.Is(cause, ErrShuttingDown):
		// The handler was cancelled by shutdown. That says nothing about
		// the task, so give it back without using an attempt.
		_, rerr := e.report(tctx, func(rctx context.Context) (store.Outcome, error) {
			return store.Outcome{State: store.TaskRunnable}, e.store.Release(rctx, c.ID, c.AttemptID)
		})
		e.logReport(log, "task released (worker shutting down)", store.Outcome{State: store.TaskRunnable}, rerr, "elapsed", elapsed)
		e.record(c.Type, elapsed, store.Outcome{State: store.TaskRunnable}, rerr)

	default:
		permanent := retry.IsPermanent(err)
		o, rerr := e.report(tctx, func(rctx context.Context) (store.Outcome, error) {
			return e.store.Fail(rctx, c.ID, c.AttemptID, errorText(err), permanent)
		})
		msg := "task failed"
		if o.State == store.TaskRetryWait {
			msg = "task failed, will retry"
		}
		e.logReport(log, msg, o, rerr, "elapsed", elapsed, "error", err, "permanent", permanent)
		e.record(c.Type, elapsed, o, rerr)
	}
}

// record turns a result report into metrics.
func (e *Executor) record(typ string, elapsed time.Duration, o store.Outcome, rerr error) {
	status := statusReportFailed
	switch {
	case errors.Is(rerr, store.ErrLostOwnership):
		status = statusRejected
	case rerr != nil:
	case o.State == store.TaskSucceeded:
		status = statusSucceeded
	case o.State == store.TaskFailed:
		status = statusFailed
	case o.State == store.TaskRetryWait:
		status = statusRetry
	case o.State == store.TaskRunnable:
		status = statusReleased
	}
	e.cfg.Metrics.attemptEnded(typ, status, elapsed.Seconds())
}

// report runs one result transition, retrying transient errors (a database
// blip) with backoff for up to reportTimeout. It gives up early when the
// lease is lost: a late report would be rejected anyway.
//
// A retry after an ambiguous commit failure (the first try committed but
// the connection dropped before the acknowledgement) gets
// ErrLostOwnership, because the task already left RUNNING. It is then
// logged and counted as a rejected write although it was ours; that
// overcount is the price of not making every transition idempotent on
// retry.
func (e *Executor) report(tctx context.Context, op func(context.Context) (store.Outcome, error)) (store.Outcome, error) {
	deadline := time.Now().Add(reportTimeout)
	for attempt := 1; ; attempt++ {
		rctx, cancel := context.WithDeadline(context.WithoutCancel(tctx), deadline)
		o, err := op(rctx)
		cancel()
		if err == nil || !transient(err) {
			return o, err
		}
		wait := reportBackoff.Delay(attempt)
		if errors.Is(context.Cause(tctx), ErrLeaseLost) || time.Now().Add(wait).After(deadline) {
			return o, err
		}
		e.log.Debug("result report failed, retrying", "attempt", attempt, "wait", wait, "error", err)
		time.Sleep(wait)
	}
}

// transient reports whether a failed transition is worth retrying. The
// store's sentinels are definitive answers; anything else is the database
// or the network.
func transient(err error) bool {
	return !errors.Is(err, store.ErrLostOwnership) &&
		!errors.Is(err, store.ErrInvalid) &&
		!errors.Is(err, store.ErrNotFound)
}

// invoke runs the handler with the task's timeout, turning a panic into an
// error.
func (e *Executor) invoke(ctx context.Context, c store.ClaimedTask, log *slog.Logger) (json.RawMessage, error) {
	h, err := e.reg.Lookup(c.Type)
	if err != nil {
		return nil, err
	}

	timeoutErr := fmt.Errorf("task timed out after %s", c.Timeout)
	tctx, cancel := context.WithTimeoutCause(ctx, c.Timeout, timeoutErr)
	defer cancel()

	t := &task.Task{
		RunID:          c.RunID.String(),
		Name:           c.Name,
		Type:           c.Type,
		Attempt:        c.Attempt,
		IdempotencyKey: c.IdempotencyKey,
		Input:          c.Input,
		ParentOutputs:  c.ParentOutputs,
		Logger:         log,
	}
	out, err := call(observability.WithLogger(tctx, log), h, t)

	// A handler that hit its deadline may return any error (or wrap
	// ctx.Err() without the cause). Make the timeout visible in the
	// recorded error. Timeouts are retryable: the next attempt may be
	// faster. Lease loss and shutdown (ctx itself done) are handled by the
	// caller.
	if err != nil && ctx.Err() == nil && errors.Is(context.Cause(tctx), timeoutErr) && !errors.Is(err, timeoutErr) {
		err = fmt.Errorf("%w: %w", timeoutErr, err)
	}
	return out, err
}

// PanicError is a handler panic converted to a (retryable) task failure. A
// task that panics every time uses up its attempts and ends FAILED instead
// of crashing the worker (§4.15).
type PanicError struct {
	Value any
	Stack []byte
}

func (p *PanicError) Error() string { return fmt.Sprintf("panic: %v\n\n%s", p.Value, p.Stack) }

// call runs h, recovering a panic. Only panics in the handler's own
// goroutine can be caught; one in a goroutine it starts still crashes the
// process.
func call(ctx context.Context, h task.Handler, t *task.Task) (out json.RawMessage, err error) {
	defer func() {
		if r := recover(); r != nil {
			out, err = nil, &PanicError{Value: r, Stack: debug.Stack()}
		}
	}()
	return h(ctx, t)
}

// logReport logs the outcome of a result report.
func (e *Executor) logReport(log *slog.Logger, msg string, o store.Outcome, rerr error, attrs ...any) {
	switch {
	case errors.Is(rerr, store.ErrLostOwnership):
		// Expected under failures: our attempt no longer owns the task
		// (we were a zombie: paused or partitioned past the lease, and the
		// reaper gave the task to someone else). Never fatal.
		e.stats.zombieWritesRejected.Add(1)
		e.cfg.Metrics.zombie.Inc()
		log.Warn("result discarded: attempt no longer owns the task", append(attrs, "error", rerr)...)
	case rerr != nil:
		// The task stays RUNNING; once heartbeats stop for it its lease
		// expires and the reaper takes it back (T7).
		log.Error("failed to record task result", append(attrs, "error", rerr)...)
	default:
		attrs = append(attrs, "state", o.State)
		if !o.RetryAt.IsZero() {
			attrs = append(attrs, "retry_at", o.RetryAt)
		}
		if o.Promoted > 0 {
			attrs = append(attrs, "promoted", o.Promoted)
		}
		if o.Skipped > 0 {
			attrs = append(attrs, "skipped", o.Skipped)
		}
		if o.RunState != "" {
			attrs = append(attrs, "run_state", o.RunState)
		}
		level := slog.LevelInfo
		if o.State == store.TaskFailed {
			level = slog.LevelWarn
		}
		log.Log(context.Background(), level, msg, attrs...)
		if o.RunState != "" {
			log.Info("run finished", "run_state", o.RunState)
		}
	}
}

// errorText makes an error message safe to store: Postgres TEXT rejects NUL
// bytes and invalid UTF-8, and cutting at a byte offset can split a
// multi-byte character. A report that failed on its own error text would
// leave the task RUNNING.
func errorText(err error) string {
	s := strings.ReplaceAll(err.Error(), "\x00", "")
	if len(s) > maxErrorText {
		s = s[:maxErrorText] + "... (truncated)"
	}
	return strings.ToValidUTF8(s, "\uFFFD")
}
