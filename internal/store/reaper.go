package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/retry"
)

// ReapReason says why the reaper took a task away from its worker.
type ReapReason string

const (
	// ReapLeaseExpired (T7): the worker stopped heartbeating (crashed,
	// paused, partitioned). The attempt counts toward max_attempts (D3), so
	// the task retries if it has attempts left.
	ReapLeaseExpired ReapReason = "lease_expired"

	// ReapTimedOut (T8): the worker is still heartbeating but the attempt
	// has run far past its execution timeout, so the handler is ignoring
	// its context. The task goes to FAILED without retrying: running it
	// again elsewhere while the hung copy may still be going would only
	// pile up stuck handlers.
	ReapTimedOut ReapReason = "timed_out"
)

// Reaped is one task the reaper took back.
type Reaped struct {
	TaskID    uuid.UUID
	RunID     uuid.UUID
	Name      string
	AttemptID uuid.UUID // the attempt that lost the task
	WorkerID  string    // the worker that held it
	Reason    ReapReason
	Outcome   Outcome
}

// reapCandidate is a row the candidate scan found. It is only a hint: the
// per-task transaction re-checks everything under locks.
type reapCandidate struct {
	taskID, runID, attemptID uuid.UUID
	name, workerID           string
}

// ReapExpiredLeases (T7) takes back up to limit RUNNING tasks whose lease
// expired: their attempt row becomes LEASE_EXPIRED, and the task goes to
// RETRY_WAIT (with backoff) or, with no attempts left, FAILED with its
// descendants SKIPPED.
//
// It is idempotent and safe to run concurrently with workers and with
// itself: a worker whose heartbeat or result lands first wins, and the task
// is simply not reaped. Once a task is reaped, the old attempt ID no longer
// owns it, so the old worker's late heartbeat or result matches 0 rows
// (ErrLostOwnership): the zombie is fenced off.
//
// Per-task failures don't stop the batch: it returns what it reaped along
// with the joined errors.
//
// Reaping is leader work: each task is reaped in its own transaction fenced
// by f (WithLeaderTx). Once the term is over, the batch stops with
// ErrNotLeader and nothing more is written.
func (s *Store) ReapExpiredLeases(ctx context.Context, f Fence, limit int) ([]Reaped, error) {
	if limit <= 0 {
		return nil, nil
	}
	// The scan uses tasks_lease_expiry_idx (partial, WHERE state =
	// 'RUNNING'). Oldest expiry first, so a backlog drains in order.
	cands, err := s.reapCandidates(ctx, `
		SELECT id, run_id, current_attempt_id, name, worker_id
		FROM tasks
		WHERE state = 'RUNNING' AND lease_expires_at < now()
		ORDER BY lease_expires_at
		LIMIT $1`, limit)
	if err != nil {
		return nil, err
	}
	return s.reapEach(ctx, f, cands, ReapLeaseExpired,
		`lease_expires_at < now()`, nil)
}

// ReapTimedOut (T8) is the execution-timeout backstop: it fails up to limit
// RUNNING tasks whose current attempt started more than timeout + grace
// ago. The worker enforces the timeout itself with context.WithTimeout;
// this only catches a handler that ignores its context, which would
// otherwise hold the task (and keep its lease alive) forever.
//
// grace keeps the backstop from racing the worker's own timeout report.
// Pass at least one lease duration. When the hung worker's next heartbeat
// matches 0 rows, it cancels the task's context.
//
// Fenced by f, like ReapExpiredLeases.
func (s *Store) ReapTimedOut(ctx context.Context, f Fence, grace time.Duration, limit int) ([]Reaped, error) {
	if limit <= 0 {
		return nil, nil
	}
	cands, err := s.reapCandidates(ctx, `
		SELECT id, run_id, current_attempt_id, name, worker_id
		FROM tasks
		WHERE state = 'RUNNING' AND started_at + timeout + $2::interval < now()
		ORDER BY started_at
		LIMIT $1`, limit, grace)
	if err != nil {
		return nil, err
	}
	return s.reapEach(ctx, f, cands, ReapTimedOut,
		`started_at + timeout + $3::interval < now()`, []any{grace})
}

func (s *Store) reapCandidates(ctx context.Context, query string, args ...any) ([]reapCandidate, error) {
	rows, err := s.pool.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("find reap candidates: %w", err)
	}
	cands, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (reapCandidate, error) {
		var c reapCandidate
		err := row.Scan(&c.taskID, &c.runID, &c.attemptID, &c.name, &c.workerID)
		return c, err
	})
	if err != nil {
		return nil, fmt.Errorf("find reap candidates: %w", err)
	}
	return cands, nil
}

// reapEach reaps every candidate in its own transaction, so one slow or
// failing run doesn't hold locks on (or roll back) the others.
//
// stillDue is the candidate condition, re-checked under the lock. Its
// parameters start at $3 ($1, $2 are the task and attempt IDs); extra holds
// their values. It is one of two constants above, never caller input.
func (s *Store) reapEach(ctx context.Context, f Fence, cands []reapCandidate, reason ReapReason, stillDue string, extra []any) ([]Reaped, error) {
	var reaped []Reaped
	var errs []error
	for _, c := range cands {
		o, ok, err := s.reapOne(ctx, f, c, reason, stillDue, extra)
		if err != nil {
			// A lost term or a cancelled context fails every remaining
			// candidate the same way: stop.
			if ctx.Err() != nil || errors.Is(err, ErrNotLeader) {
				errs = append(errs, err)
				break
			}
			errs = append(errs, fmt.Errorf("reap task %s: %w", c.taskID, err))
			continue
		}
		if ok {
			reaped = append(reaped, Reaped{
				TaskID: c.taskID, RunID: c.runID, Name: c.name,
				AttemptID: c.attemptID, WorkerID: c.workerID,
				Reason: reason, Outcome: o,
			})
		}
	}
	return reaped, errors.Join(errs...)
}

// reapOne takes one task back, if it is still due, in a transaction fenced
// by f. ok is false when the worker won the race (heartbeat, result or
// release landed between the scan and the lock): nothing was written.
//
// Lock order: the fence takes a shared lock on leader_lease first, then
// lockRun takes the run and task. The elector only ever locks leader_lease
// on its own, so this order can't deadlock with it.
func (s *Store) reapOne(ctx context.Context, f Fence, c reapCandidate, reason ReapReason, stillDue string, extra []any) (o Outcome, ok bool, err error) {
	err = s.WithLeaderTx(ctx, f, func(tx pgx.Tx) error {
		// Same lock order as every other terminal transition: run row
		// first, then the task (see lockRun).
		runID, err := lockRun(ctx, tx, c.taskID)
		if err != nil {
			return err
		}

		// Re-check under the task's row lock. Pinning current_attempt_id
		// to the one the scan saw makes this a conditional transition like
		// the worker's own: if the task moved on in the meantime (even to
		// a new RUNNING attempt), this matches nothing.
		var p retry.Policy
		var attempt int
		args := append([]any{c.taskID, c.attemptID}, extra...)
		err = tx.QueryRow(ctx, `
			SELECT attempt_count, max_attempts, base_delay, max_delay
			FROM tasks
			WHERE id = $1 AND state = 'RUNNING' AND current_attempt_id = $2
			  AND `+stillDue+`
			FOR UPDATE`, args...).Scan(&attempt, &p.MaxAttempts, &p.BaseDelay, &p.MaxDelay)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil // not due any more; ok stays false
		}
		if err != nil {
			return fmt.Errorf("recheck: %w", err)
		}

		end := attemptEnd{attempt: attempt, policy: p}
		switch reason {
		case ReapLeaseExpired:
			end.state = "LEASE_EXPIRED"
			end.errText = fmt.Sprintf("lease expired: worker %s stopped heartbeating", c.workerID)
		case ReapTimedOut:
			end.state = "FAILED"
			end.errText = fmt.Sprintf("execution timeout exceeded on worker %s (reaper backstop: the handler ignored its context)", c.workerID)
			end.permanent = true
		}
		o, err = endAttempt(ctx, tx, runID, c.taskID, c.attemptID, end)
		if err != nil {
			return err
		}
		ok = true
		return nil
	})
	if err != nil {
		return Outcome{}, false, err
	}
	return o, ok, nil
}
