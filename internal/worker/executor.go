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
	"time"

	"github.com/google/uuid"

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
}

const (
	// reportTimeout bounds one result report. Reports use a context that
	// survives shutdown, so a task that finished during shutdown still gets
	// recorded.
	reportTimeout = 10 * time.Second

	// maxErrorText caps task_attempts.error_text. A panic stack or a huge
	// error message shouldn't bloat the table.
	maxErrorText = 8 << 10
)

// Executor claims and runs tasks until its context is cancelled.
type Executor struct {
	store Store
	reg   *task.Registry
	cfg   Config
	log   *slog.Logger
}

// New returns an Executor. Concurrency below 1 is treated as 1.
func New(s Store, reg *task.Registry, cfg Config, log *slog.Logger) *Executor {
	cfg.Concurrency = max(cfg.Concurrency, 1)
	return &Executor{store: s, reg: reg, cfg: cfg, log: log}
}

// Run is the claim loop. It returns when ctx is cancelled, after every
// in-flight task has stopped and been reported. In-flight handlers see ctx's
// cancellation; tasks they don't finish are released (T9).
func (e *Executor) Run(ctx context.Context) error {
	var wg sync.WaitGroup
	defer wg.Wait()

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
				return nil
			case <-freed:
				continue
			}
		}

		claimed, err := e.store.Claim(ctx, e.cfg.WorkerID, free, e.cfg.Lease)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			e.log.Error("claim failed", "error", err)
		}
		for _, c := range claimed {
			slots <- struct{}{} // never blocks: we claimed at most free
			wg.Go(func() {
				defer func() {
					<-slots
					select {
					case freed <- struct{}{}:
					default: // a wake-up is already pending
					}
				}()
				e.execute(ctx, c)
			})
		}

		// Got everything we asked for: there may be more, claim again now.
		// Otherwise the queue is drained (or the claim failed): wait.
		if err == nil && len(claimed) == free {
			continue
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(e.cfg.PollInterval):
		}
	}
}

// execute runs one claimed task and reports its result.
func (e *Executor) execute(ctx context.Context, c store.ClaimedTask) {
	log := e.log.With("run_id", c.RunID, "task", c.Name, "task_id", c.ID, "type", c.Type, "attempt", c.Attempt)
	log.Info("task started")
	start := time.Now()

	out, err := e.invoke(ctx, c, log)
	elapsed := time.Since(start)

	rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), reportTimeout)
	defer cancel()

	switch {
	case err == nil:
		o, rerr := e.store.Complete(rctx, c.ID, c.AttemptID, out)
		e.logReport(log, "task succeeded", o, rerr, "elapsed", elapsed)

	case ctx.Err() != nil:
		// The worker is shutting down and cancelled the handler. That says
		// nothing about the task, so give it back without using an attempt.
		rerr := e.store.Release(rctx, c.ID, c.AttemptID)
		e.logReport(log, "task released (worker shutting down)", store.Outcome{State: store.TaskRunnable}, rerr, "elapsed", elapsed)

	default:
		permanent := retry.IsPermanent(err)
		o, rerr := e.store.Fail(rctx, c.ID, c.AttemptID, errorText(err), permanent)
		msg := "task failed"
		if o.State == store.TaskRetryWait {
			msg = "task failed, will retry"
		}
		e.logReport(log, msg, o, rerr, "elapsed", elapsed, "error", err, "permanent", permanent)
	}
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
	out, err := call(tctx, h, t)

	// A handler that hit its deadline may return any error (or wrap
	// ctx.Err() without the cause). Make the timeout visible in the
	// recorded error. Timeouts are retryable: the next attempt may be
	// faster. Shutdown (ctx itself done) is handled by the caller.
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
		// Expected under failures: our attempt no longer owns the task.
		log.Warn("result discarded: attempt no longer owns the task", append(attrs, "error", rerr)...)
	case rerr != nil:
		// The task stays RUNNING until its lease expires; recovering it is
		// the reaper's job (a later phase).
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
