package store

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// EventTaskRedriven is emitted when an operator re-drives a FAILED task.
const EventTaskRedriven = "task.redriven"

type taskRedrivenEvent struct {
	RunID     uuid.UUID `json:"run_id"`
	TaskID    uuid.UUID `json:"task_id"`
	Task      string    `json:"task"`
	Unskipped int       `json:"unskipped"`
}

// Redrive describes what RedriveTask did.
type Redrive struct {
	TaskID uuid.UUID
	RunID  uuid.UUID
	Name   string
	// Unskipped counts SKIPPED descendants put back to PENDING.
	Unskipped int
	// RunReopened: the run was FAILED and is RUNNING again.
	RunReopened bool
}

// ErrNotFailed: RedriveTask was asked to re-drive a task that isn't FAILED.
var ErrNotFailed = errors.New("task is not FAILED")

// RedriveTask (T10) is the operator's manual retry of a dead-lettered
// (FAILED) task (design-plan §4.15). In one transaction, under the run lock
// like every other transition that can change the run's state (D6), it:
//
//  1. moves the task FAILED -> RUNNABLE with a fresh retry budget
//     (attempt_count = 0),
//  2. puts its SKIPPED descendants back to PENDING, except those that
//     also descend from another task of the run that is still FAILED,
//  3. reopens the run if it had finished (FAILED -> RUNNING),
//  4. writes a task.redriven outbox event.
//
// From there the task is an ordinary RUNNABLE task: any worker claims it,
// and its success promotes the descendants through T4 as usual.
//
// Budget policy: the attempt count is reset, so the task gets its full
// max_attempts again. The operator re-drives because they fixed something
// (a downstream service, a bug); one attempt only would make a transient
// failure right after the fix final again. History is not lost: attempt
// rows are kept and attempt_number keeps counting up.
//
// Why step 2 checks other FAILED tasks: a descendant reachable from a
// second failed task can never run until that one is re-driven too. Put
// back to PENDING it would never be promoted, and the run could never
// finish. Its pending_parents is still right either way, because SKIP never
// touched it (see Complete); and every descendant put back to PENDING has
// at least one parent not SUCCEEDED (the re-driven task or a SKIPPED task
// between them), so the tasks_pending_has_parents constraint holds.
//
// ErrNotFound: no such task. ErrNotFailed: the task is not FAILED (already
// re-driven, or never failed).
func (s *Store) RedriveTask(ctx context.Context, taskID uuid.UUID) (Redrive, error) {
	r := Redrive{TaskID: taskID}
	err := WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		runID, err := lockRun(ctx, tx, taskID)
		if err != nil {
			return err
		}
		r.RunID = runID

		// A FAILED task has run, so its pending_parents is 0 and RUNNABLE is
		// allowed (tasks_ready_has_no_parents). current_attempt_id keeps
		// naming the last attempt until the next claim replaces it.
		err = tx.QueryRow(ctx, `
			UPDATE tasks
			SET state = 'RUNNABLE', attempt_count = 0, finished_at = NULL,
			    run_after = now(), ready_at = now()
			WHERE id = $1 AND state = 'FAILED'
			RETURNING name`, taskID).Scan(&r.Name)
		if errors.Is(err, pgx.ErrNoRows) {
			return fmt.Errorf("redrive task %s: %w", taskID, ErrNotFailed)
		}
		if err != nil {
			return fmt.Errorf("redrive task: %w", translate(err))
		}

		// redriven: every descendant of the task. blocked: every descendant
		// of a task of this run that is still FAILED (the re-driven one is
		// RUNNABLE by now, so it isn't among them).
		tag, err := tx.Exec(ctx, `
			WITH RECURSIVE
			redriven (id) AS (
				SELECT child_task_id FROM task_dependencies WHERE parent_task_id = $1
				UNION
				SELECT d.child_task_id
				FROM task_dependencies d JOIN redriven r ON d.parent_task_id = r.id
			),
			blocked (id) AS (
				SELECT d.child_task_id
				FROM task_dependencies d JOIN tasks f ON f.id = d.parent_task_id
				WHERE f.run_id = $2 AND f.state = 'FAILED'
				UNION
				SELECT d.child_task_id
				FROM task_dependencies d JOIN blocked b ON d.parent_task_id = b.id
			)
			UPDATE tasks
			SET state = 'PENDING', finished_at = NULL
			WHERE id IN (SELECT id FROM redriven)
			  AND id NOT IN (SELECT id FROM blocked)
			  AND state = 'SKIPPED'`, taskID, runID)
		if err != nil {
			return fmt.Errorf("unskip descendants: %w", translate(err))
		}
		r.Unskipped = int(tag.RowsAffected())

		// The run may still be RUNNING (other branches were running when
		// the task failed); then there is nothing to reopen.
		tag, err = tx.Exec(ctx, `
			UPDATE workflow_runs SET state = 'RUNNING', finished_at = NULL
			WHERE id = $1 AND state <> 'RUNNING'`, runID)
		if err != nil {
			return fmt.Errorf("reopen run: %w", translate(err))
		}
		r.RunReopened = tag.RowsAffected() == 1

		return emit(ctx, tx, EventTaskRedriven, taskRedrivenEvent{
			RunID: runID, TaskID: taskID, Task: r.Name, Unskipped: r.Unskipped,
		})
	})
	if err != nil {
		return Redrive{}, err
	}
	return r, nil
}
