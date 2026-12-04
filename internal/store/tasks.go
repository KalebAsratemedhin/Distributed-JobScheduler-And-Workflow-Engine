package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/retry"
)

// ClaimedTask is a task a worker now owns, with everything needed to run it.
// AttemptID is the ownership token (D4): every later write for this attempt
// is conditional on it.
type ClaimedTask struct {
	ID             uuid.UUID
	RunID          uuid.UUID
	Name           string
	Type           string
	Input          json.RawMessage
	IdempotencyKey string

	AttemptID uuid.UUID
	// Attempt is tasks.attempt_count after this claim: the 1-based number of
	// this attempt within the retry budget. Backoff and CanRetry use it.
	Attempt     int
	MaxAttempts int
	Timeout     time.Duration

	LeaseExpiresAt time.Time

	// QueueWait is how long the task was claimable before this claim took
	// it: now() - greatest(ready_at, run_after), by the database clock. For
	// the task_queue_wait_seconds metric only.
	QueueWait time.Duration

	// ParentOutputs maps each parent's name to its output (nil if it had
	// none). Parents are all SUCCEEDED, or this task couldn't be claimed.
	ParentOutputs map[string]json.RawMessage
}

// Outcome describes what a terminal-or-retry transition did. Callers use it
// for logs; tests use it to assert the side effects.
type Outcome struct {
	// State is the task's new state.
	State TaskState
	// RetryAt is when a RETRY_WAIT task becomes claimable again (zero
	// otherwise). Computed by the database clock (D8).
	RetryAt time.Time
	// Promoted counts children that became RUNNABLE (success only).
	Promoted int
	// Skipped counts descendants marked SKIPPED (FAILED only).
	Skipped int
	// RunState is the run's new state if this transition finished the run,
	// "" if the run is still RUNNING.
	RunState RunState
}

// Claim (T2) takes up to limit claimable tasks for workerID and gives it a
// lease of the given length on each. It returns no tasks and no error when
// nothing is claimable.
//
// Claimable means RUNNABLE, or RETRY_WAIT whose backoff has elapsed: the
// claim query promotes RETRY_WAIT itself, so no background job is needed
// (D2). Both cases share the condition run_after <= now().
//
// One statement does all of it: pick rows with FOR UPDATE SKIP LOCKED, move
// them to RUNNING with a fresh attempt ID, and insert the matching
// task_attempts rows. The circular FK tasks.current_attempt_id ->
// task_attempts is checked at the end of the statement, when both sides
// exist.
func (s *Store) Claim(ctx context.Context, workerID string, limit int, lease time.Duration) ([]ClaimedTask, error) {
	if limit <= 0 {
		return nil, nil
	}
	var claimed []ClaimedTask
	err := WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		// The picked CTE's WHERE matches the tasks_claim_idx predicate
		// literally (state IN ('RUNNABLE', 'RETRY_WAIT')) so the planner can
		// use the partial index.
		//
		// SKIP LOCKED: a row another worker is claiming right now is skipped
		// rather than waited for, so concurrent claimers never block each
		// other and never get the same task.
		//
		// attempt_number counts every execution (max + 1). It can differ from
		// attempt_count, which a graceful release (T9) gives back.
		rows, err := tx.Query(ctx, `
			WITH picked AS (
				SELECT id
				FROM tasks
				WHERE state IN ('RUNNABLE', 'RETRY_WAIT') AND run_after <= now()
				ORDER BY priority DESC, run_after
				LIMIT $1
				FOR UPDATE SKIP LOCKED
			),
			claimed AS (
				UPDATE tasks t
				SET state              = 'RUNNING',
				    attempt_count      = t.attempt_count + 1,
				    current_attempt_id = gen_random_uuid(),
				    worker_id          = $2,
				    lease_expires_at   = now() + $3::interval,
				    started_at         = now()
				FROM picked
				WHERE t.id = picked.id
				RETURNING t.id, t.run_id, t.name, t.task_type, t.input, t.idempotency_key,
				          t.current_attempt_id, t.attempt_count, t.max_attempts, t.timeout,
				          t.lease_expires_at,
				          greatest(now() - greatest(t.ready_at, t.run_after), '0'::interval) AS queue_wait
			),
			attempts AS (
				INSERT INTO task_attempts (id, task_id, attempt_number, worker_id)
				SELECT c.current_attempt_id, c.id,
				       coalesce((SELECT max(a.attempt_number) FROM task_attempts a WHERE a.task_id = c.id), 0) + 1,
				       $2
				FROM claimed c
			)
			SELECT id, run_id, name, task_type, input, idempotency_key,
			       current_attempt_id, attempt_count, max_attempts, timeout, lease_expires_at, queue_wait
			FROM claimed`,
			limit, workerID, lease)
		if err != nil {
			return fmt.Errorf("claim: %w", err)
		}
		claimed, err = pgx.CollectRows(rows, func(row pgx.CollectableRow) (ClaimedTask, error) {
			var c ClaimedTask
			err := row.Scan(&c.ID, &c.RunID, &c.Name, &c.Type, &c.Input, &c.IdempotencyKey,
				&c.AttemptID, &c.Attempt, &c.MaxAttempts, &c.Timeout, &c.LeaseExpiresAt, &c.QueueWait)
			return c, err
		})
		if err != nil {
			return fmt.Errorf("claim: %w", translate(err))
		}
		if len(claimed) == 0 {
			return nil
		}
		return loadParentOutputs(ctx, tx, claimed)
	})
	if err != nil {
		return nil, err
	}
	return claimed, nil
}

// loadParentOutputs fills ParentOutputs for every claimed task in one query.
func loadParentOutputs(ctx context.Context, tx pgx.Tx, claimed []ClaimedTask) error {
	ids := make([]uuid.UUID, len(claimed))
	byID := make(map[uuid.UUID]*ClaimedTask, len(claimed))
	for i := range claimed {
		ids[i] = claimed[i].ID
		claimed[i].ParentOutputs = map[string]json.RawMessage{}
		byID[claimed[i].ID] = &claimed[i]
	}
	rows, err := tx.Query(ctx, `
		SELECT d.child_task_id, p.name, p.output
		FROM task_dependencies d
		JOIN tasks p ON p.id = d.parent_task_id
		WHERE d.child_task_id = ANY($1)`, ids)
	if err != nil {
		return fmt.Errorf("load parent outputs: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var child uuid.UUID
		var name string
		var out json.RawMessage
		if err := rows.Scan(&child, &name, &out); err != nil {
			return fmt.Errorf("load parent outputs: %w", err)
		}
		byID[child].ParentOutputs[name] = out
	}
	return rows.Err()
}

// Complete (T4) records a successful attempt. In one transaction it:
//
//  1. locks the run row (see lockRun for why it comes first),
//  2. moves the task RUNNING -> SUCCEEDED, conditional on attemptID still
//     owning it, and stores output,
//  3. finishes the attempt row and writes a task.succeeded outbox event,
//  4. decrements pending_parents on every child, promoting those that reach
//     0 to RUNNABLE (D1),
//  5. finishes the run if this was its last open task (D6), with a
//     run.finished event.
//
// A zombie's Complete matches no row and rolls back, so it never emits an
// event: events come only from transitions that actually happened.
//
// ErrLostOwnership means the attempt no longer owns the task (a zombie, or
// another actor moved it): nothing is written and the result must be
// discarded.
func (s *Store) Complete(ctx context.Context, taskID, attemptID uuid.UUID, output json.RawMessage) (Outcome, error) {
	if len(output) > 0 && !json.Valid(output) {
		return Outcome{}, fmt.Errorf("%w: task output is not valid JSON", ErrInvalid)
	}
	var out any // nil -> SQL NULL
	if len(output) > 0 {
		out = string(output)
	}

	o := Outcome{State: TaskSucceeded}
	err := WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		runID, err := lockRun(ctx, tx, taskID)
		if err != nil {
			return err
		}

		ev := taskEvent{RunID: runID, TaskID: taskID}
		err = tx.QueryRow(ctx, `
			UPDATE tasks
			SET state = 'SUCCEEDED', output = $3::jsonb, finished_at = now(),
			    worker_id = NULL, lease_expires_at = NULL
			WHERE id = $1 AND state = 'RUNNING' AND current_attempt_id = $2
			RETURNING name, attempt_count`,
			taskID, attemptID, out).Scan(&ev.Task, &ev.Attempt)
		if errors.Is(err, pgx.ErrNoRows) {
			return fmt.Errorf("complete task %s: %w", taskID, ErrLostOwnership)
		}
		if err != nil {
			return fmt.Errorf("complete task: %w", translate(err))
		}

		if err := finishAttempt(ctx, tx, attemptID, "SUCCEEDED", nil); err != nil {
			return err
		}
		if err := emit(ctx, tx, EventTaskSucceeded, ev); err != nil {
			return err
		}

		// Decrement, then promote the children that hit 0. The decrement is
		// relative (pending_parents - 1), never "read, compute, write", so
		// two parents finishing at once can't both write the same value:
		// Postgres row-locks each child and the second UPDATE re-reads the
		// row after the first commits. (Here the run lock already serializes
		// them; the relative update keeps this safe on its own.)
		//
		// In SET, column references see the row's *old* values, so
		// "pending_parents = 1" means "this decrement brings it to 0".
		//
		// SKIPPED children are decremented too but never promoted: their
		// count must keep meaning "parents not yet SUCCEEDED" so a re-drive
		// (T10) can put them back to PENDING with a correct count. A SKIPPED
		// child always has a non-succeeded ancestor path, so it can't reach
		// 0 here.
		// RETURNING sees the new values, so it reports which children this
		// decrement promoted.
		//
		// ready_at records the promotion time, for the queue-wait metric.
		//
		// run_after is left alone (it is still the run's creation time), so
		// claims order promoted tasks oldest run first. Setting it to now()
		// would also make the task briefly unclaimable if the DB host's wall
		// clock steps backwards (NTP, VM time sync), which happens.
		rows, err := tx.Query(ctx, `
			UPDATE tasks c
			SET pending_parents = c.pending_parents - 1,
			    state = CASE WHEN c.state = 'PENDING' AND c.pending_parents = 1 THEN 'RUNNABLE' ELSE c.state END,
			    ready_at = CASE WHEN c.state = 'PENDING' AND c.pending_parents = 1 THEN now() ELSE c.ready_at END
			FROM task_dependencies d
			WHERE d.parent_task_id = $1
			  AND c.id = d.child_task_id
			  AND c.state IN ('PENDING', 'SKIPPED')
			RETURNING c.state = 'RUNNABLE'`,
			taskID)
		if err != nil {
			return fmt.Errorf("promote children: %w", err)
		}
		promoted, err := pgx.CollectRows(rows, pgx.RowTo[bool])
		if err != nil {
			return fmt.Errorf("promote children: %w", translate(err))
		}
		for _, p := range promoted {
			if p {
				o.Promoted++
			}
		}

		o.RunState, err = finishRunIfDone(ctx, tx, runID)
		return err
	})
	if err != nil {
		return Outcome{}, err
	}
	return o, nil
}

// Fail (T5/T6) records a failed attempt. errText is stored on the attempt
// row for debugging.
//
//   - permanent, or no attempts left: RUNNING -> FAILED, every transitive
//     descendant -> SKIPPED (D7), and the run finishes if nothing is open.
//   - otherwise: RUNNING -> RETRY_WAIT with run_after = now() + backoff, a
//     full-jitter delay from the task's retry policy. The claim query picks
//     it up once run_after passes (D2).
//
// ErrLostOwnership as for Complete.
func (s *Store) Fail(ctx context.Context, taskID, attemptID uuid.UUID, errText string, permanent bool) (Outcome, error) {
	var o Outcome
	err := WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		runID, err := lockRun(ctx, tx, taskID)
		if err != nil {
			return err
		}

		// Read the retry state under the same ownership guard. FOR UPDATE
		// is redundant with the run lock today but keeps this correct if
		// the lock order ever changes.
		var p retry.Policy
		var attempt int
		err = tx.QueryRow(ctx, `
			SELECT attempt_count, max_attempts, base_delay, max_delay
			FROM tasks
			WHERE id = $1 AND state = 'RUNNING' AND current_attempt_id = $2
			FOR UPDATE`,
			taskID, attemptID).Scan(&attempt, &p.MaxAttempts, &p.BaseDelay, &p.MaxDelay)
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return fmt.Errorf("fail task %s: %w", taskID, ErrLostOwnership)
			}
			return fmt.Errorf("fail task: %w", err)
		}

		o, err = endAttempt(ctx, tx, runID, taskID, attemptID, attemptEnd{
			state: "FAILED", errText: errText, attempt: attempt, policy: p, permanent: permanent,
		})
		return err
	})
	if err != nil {
		return Outcome{}, err
	}
	return o, nil
}

// attemptEnd describes how an attempt that did not succeed ended.
type attemptEnd struct {
	// state is the task_attempts.state to record: FAILED (the worker
	// reported an error, or the reaper's timeout backstop) or LEASE_EXPIRED
	// (the reaper found the lease expired).
	state   string
	errText string
	// attempt is the task's attempt_count: the 1-based number of the attempt
	// that just ended. policy is the task's retry policy.
	attempt int
	policy  retry.Policy
	// permanent skips the retry even if attempts remain.
	permanent bool
}

// endAttempt is the shared tail of every unsuccessful attempt (T5/T6 from
// the worker, T7/T8 from the reaper). The caller holds the run lock and has
// verified, under FOR UPDATE, that attemptID still owns the RUNNING task.
//
// It finishes the attempt row, then either moves the task to RETRY_WAIT
// with a backoff, or to FAILED with its descendants SKIPPED and the run
// closed if nothing is open any more.
func endAttempt(ctx context.Context, tx pgx.Tx, runID, taskID, attemptID uuid.UUID, e attemptEnd) (Outcome, error) {
	var o Outcome
	if err := finishAttempt(ctx, tx, attemptID, e.state, &e.errText); err != nil {
		return o, err
	}

	if !e.permanent && e.policy.CanRetry(e.attempt) {
		o.State = TaskRetryWait
		err := tx.QueryRow(ctx, `
			UPDATE tasks
			SET state = 'RETRY_WAIT', run_after = now() + $3::interval,
			    worker_id = NULL, lease_expires_at = NULL
			WHERE id = $1 AND state = 'RUNNING' AND current_attempt_id = $2
			RETURNING run_after`,
			taskID, attemptID, e.policy.Delay(e.attempt)).Scan(&o.RetryAt)
		if err != nil {
			return o, fmt.Errorf("retry task: %w", translate(err))
		}
		return o, nil
	}

	o.State = TaskFailed
	ev := taskEvent{RunID: runID, TaskID: taskID, Attempt: e.attempt, Error: e.errText}
	err := tx.QueryRow(ctx, `
		UPDATE tasks
		SET state = 'FAILED', finished_at = now(),
		    worker_id = NULL, lease_expires_at = NULL
		WHERE id = $1 AND state = 'RUNNING' AND current_attempt_id = $2
		RETURNING name`,
		taskID, attemptID).Scan(&ev.Task)
	if errors.Is(err, pgx.ErrNoRows) {
		return o, fmt.Errorf("fail task %s: %w", taskID, ErrLostOwnership)
	}
	if err != nil {
		return o, fmt.Errorf("fail task: %w", translate(err))
	}
	// Only the final failure is an event: a retry is internal detail, and
	// consumers would otherwise see "failed" for a task that later succeeds.
	if err := emit(ctx, tx, EventTaskFailed, ev); err != nil {
		return o, err
	}
	if o.Skipped, err = skipDescendants(ctx, tx, taskID); err != nil {
		return o, err
	}
	o.RunState, err = finishRunIfDone(ctx, tx, runID)
	return o, err
}

// Heartbeat (T3) extends the lease of each of workerID's attempts that
// still owns its task, in one statement, and returns the attempt IDs it
// renewed. An attempt missing from the result has lost its task (the reaper
// took it back after the lease expired, or the timeout backstop failed it)
// and its worker must stop working on it.
//
// The lease is measured from the database's now() at the moment the UPDATE
// runs (D8), so the new expiry is never earlier than one computed from the
// moment the worker sent the request (D9 relies on this).
func (s *Store) Heartbeat(ctx context.Context, workerID string, leases []Lease, lease time.Duration) ([]uuid.UUID, error) {
	if len(leases) == 0 {
		return nil, nil
	}
	taskIDs := make([]uuid.UUID, len(leases))
	attemptIDs := make([]uuid.UUID, len(leases))
	for i, l := range leases {
		taskIDs[i], attemptIDs[i] = l.TaskID, l.AttemptID
	}
	// unnest pairs the two arrays row by row, so each task is matched by
	// its primary key and renewed only if its current attempt is ours.
	// worker_id is redundant with the attempt ID but makes a mixed-up
	// caller harmless.
	rows, err := s.pool.Query(ctx, `
		UPDATE tasks t
		SET lease_expires_at = now() + $3::interval
		FROM unnest($1::uuid[], $2::uuid[]) AS l (task_id, attempt_id)
		WHERE t.id = l.task_id
		  AND t.current_attempt_id = l.attempt_id
		  AND t.state = 'RUNNING'
		  AND t.worker_id = $4
		RETURNING t.current_attempt_id`,
		taskIDs, attemptIDs, lease, workerID)
	if err != nil {
		return nil, fmt.Errorf("heartbeat: %w", err)
	}
	renewed, err := pgx.CollectRows(rows, pgx.RowTo[uuid.UUID])
	if err != nil {
		return nil, fmt.Errorf("heartbeat: %w", translate(err))
	}
	return renewed, nil
}

// Lease identifies one attempt's hold on a task, for Heartbeat.
type Lease struct {
	TaskID    uuid.UUID
	AttemptID uuid.UUID
}

// Release (T9) gives a task back without consuming an attempt: RUNNING ->
// RUNNABLE, attempt_count - 1, attempt row RELEASED. A worker calls it when
// it is shutting down and cancels a task it had not finished, so another
// worker can claim it immediately instead of waiting for the lease to
// expire, and a deploy doesn't use up a task's retry budget (D3).
//
// ErrLostOwnership as for Complete.
func (s *Store) Release(ctx context.Context, taskID, attemptID uuid.UUID) error {
	return WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `
			UPDATE tasks
			SET state = 'RUNNABLE', attempt_count = attempt_count - 1, run_after = now(),
			    worker_id = NULL, lease_expires_at = NULL
			WHERE id = $1 AND state = 'RUNNING' AND current_attempt_id = $2`,
			taskID, attemptID)
		if err != nil {
			return fmt.Errorf("release task: %w", translate(err))
		}
		if err := requireOneRow(tag); err != nil {
			return fmt.Errorf("release task %s: %w", taskID, err)
		}
		return finishAttempt(ctx, tx, attemptID, "RELEASED", nil)
	})
}

// lockRun locks the row of the run that taskID belongs to and returns its ID.
//
// Every transition that can end a task takes this lock first. Two reasons:
//
//   - Run completion (D6): "are all tasks terminal?" is a read-then-write.
//     Two final tasks finishing at once would each see the other still
//     RUNNING and neither would close the run. With the lock, the second
//     waits, and under READ COMMITTED its next statement takes a fresh
//     snapshot that sees the first one's commit.
//   - Deadlock freedom: a transition touches several task rows (its own,
//     children, descendants). Taking the run lock before any of them gives
//     every transition in a run the same lock order.
//
// The cost is that terminal transitions of one run are serialized. Each is a
// few short statements, so this only matters for very wide runs.
//
// FOR UPDATE OF r locks only the run row, not the task row it is joined to.
func lockRun(ctx context.Context, tx pgx.Tx, taskID uuid.UUID) (uuid.UUID, error) {
	var runID uuid.UUID
	err := tx.QueryRow(ctx, `
		SELECT r.id
		FROM workflow_runs r JOIN tasks t ON t.run_id = r.id
		WHERE t.id = $1
		FOR UPDATE OF r`, taskID).Scan(&runID)
	if err != nil {
		return uuid.Nil, fmt.Errorf("lock run of task %s: %w", taskID, translate(err))
	}
	return runID, nil
}

// finishAttempt ends a RUNNING attempt row. The task-row update in the same
// transaction is the ownership check; this one must also match exactly one
// row, or the two tables disagree.
func finishAttempt(ctx context.Context, tx pgx.Tx, attemptID uuid.UUID, state string, errText *string) error {
	tag, err := tx.Exec(ctx, `
		UPDATE task_attempts
		SET state = $2, error_text = $3, finished_at = now()
		WHERE id = $1 AND state = 'RUNNING'`,
		attemptID, state, errText)
	if err != nil {
		return fmt.Errorf("finish attempt: %w", translate(err))
	}
	if err := requireOneRow(tag); err != nil {
		return fmt.Errorf("finish attempt %s: %w", attemptID, err)
	}
	return nil
}

// skipDescendants marks every transitive descendant of a FAILED task SKIPPED
// (D7) in one statement and returns how many it marked.
//
// UNION (not UNION ALL) drops duplicates, so a diamond below the failed task
// is visited once, and it also stops the recursion if a cycle ever slipped
// in. Only PENDING tasks change: a descendant of a task that never
// succeeded can't be anything else, and already-SKIPPED ones (reached via
// another failed parent) stay as they are. pending_parents is not touched
// (see Complete).
func skipDescendants(ctx context.Context, tx pgx.Tx, taskID uuid.UUID) (int, error) {
	tag, err := tx.Exec(ctx, `
		WITH RECURSIVE descendants (id) AS (
			SELECT child_task_id FROM task_dependencies WHERE parent_task_id = $1
			UNION
			SELECT d.child_task_id
			FROM task_dependencies d JOIN descendants ON d.parent_task_id = descendants.id
		)
		UPDATE tasks
		SET state = 'SKIPPED', finished_at = now()
		WHERE id IN (SELECT id FROM descendants) AND state = 'PENDING'`,
		taskID)
	if err != nil {
		return 0, fmt.Errorf("skip descendants: %w", translate(err))
	}
	return int(tag.RowsAffected()), nil
}

// finishRunIfDone closes the run when none of its tasks is open any more:
// FAILED if any task FAILED, SUCCEEDED otherwise. It returns the new state,
// or "" if the run is still open. The caller must hold the run lock
// (lockRun), which is what makes the count trustworthy.
func finishRunIfDone(ctx context.Context, tx pgx.Tx, runID uuid.UUID) (RunState, error) {
	var open, failed int
	err := tx.QueryRow(ctx, `
		SELECT count(*) FILTER (WHERE state NOT IN ('SUCCEEDED', 'FAILED', 'SKIPPED')),
		       count(*) FILTER (WHERE state = 'FAILED')
		FROM tasks WHERE run_id = $1`, runID).Scan(&open, &failed)
	if err != nil {
		return "", fmt.Errorf("count open tasks: %w", err)
	}
	if open > 0 {
		return "", nil
	}
	state := RunSucceeded
	if failed > 0 {
		state = RunFailed
	}
	tag, err := tx.Exec(ctx, `
		UPDATE workflow_runs SET state = $2, finished_at = now()
		WHERE id = $1 AND state = 'RUNNING'`, runID, state)
	if err != nil {
		return "", fmt.Errorf("finish run: %w", translate(err))
	}
	if tag.RowsAffected() == 0 {
		return "", nil // already closed; can't happen under the run lock
	}
	if err := emit(ctx, tx, EventRunFinished, runFinishedEvent{RunID: runID, State: state}); err != nil {
		return "", err
	}
	return state, nil
}
