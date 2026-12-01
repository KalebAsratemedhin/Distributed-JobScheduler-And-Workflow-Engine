package store

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// Ping checks the database is reachable (for health checks).
func (s *Store) Ping(ctx context.Context) error {
	return s.pool.Ping(ctx)
}

// LatestDefinition returns the highest version of the named workflow, or
// ErrNotFound.
func (s *Store) LatestDefinition(ctx context.Context, name string) (Definition, error) {
	return latestDefinition(ctx, s.pool, name)
}

// latestDefinition is LatestDefinition on any DBTX, so a transaction (the
// schedule firer) can resolve the version it starts a run of.
func latestDefinition(ctx context.Context, db DBTX, name string) (Definition, error) {
	var d Definition
	var raw []byte
	err := db.QueryRow(ctx, `
		SELECT id, name, version, dag, created_at
		FROM workflow_definitions
		WHERE name = $1
		ORDER BY version DESC
		LIMIT 1`, name).Scan(&d.ID, &d.Name, &d.Version, &raw, &d.CreatedAt)
	if err != nil {
		return Definition{}, fmt.Errorf("workflow %q: %w", name, translate(err))
	}
	if err := json.Unmarshal(raw, &d.Workflow); err != nil {
		return Definition{}, fmt.Errorf("decode definition %s: %w", d.ID, err)
	}
	return d, nil
}

// RunDetail is a run with its definition and every task, for status views.
type RunDetail struct {
	Run
	WorkflowName    string
	WorkflowVersion int
	Tasks           []TaskView
}

// TaskView is the read-only state of one task.
type TaskView struct {
	ID             uuid.UUID
	Name           string
	Type           string
	State          TaskState
	DependsOn      []string
	PendingParents int
	AttemptCount   int
	MaxAttempts    int
	Output         json.RawMessage
	LastError      *string // error_text of the most recent failed attempt
	RunAfter       time.Time
	StartedAt      *time.Time
	FinishedAt     *time.Time
}

// GetRun returns a run and its tasks (sorted by name), or ErrNotFound.
//
// The two queries run in one REPEATABLE READ, read-only transaction so they
// see the same snapshot: otherwise a run that finishes between them could be
// shown as RUNNING with every task terminal.
func (s *Store) GetRun(ctx context.Context, id uuid.UUID) (RunDetail, error) {
	var d RunDetail
	err := pgx.BeginTxFunc(ctx, s.pool, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly},
		func(tx pgx.Tx) error {
			err := tx.QueryRow(ctx, `
				SELECT r.id, r.definition_id, r.state, r.input, coalesce(r.idempotency_key, ''),
				       r.created_at, r.finished_at, d.name, d.version
				FROM workflow_runs r JOIN workflow_definitions d ON d.id = r.definition_id
				WHERE r.id = $1`, id).Scan(&d.ID, &d.DefinitionID, &d.State, &d.Input, &d.IdempotencyKey,
				&d.CreatedAt, &d.FinishedAt, &d.WorkflowName, &d.WorkflowVersion)
			if err != nil {
				return fmt.Errorf("run %s: %w", id, translate(err))
			}

			rows, err := tx.Query(ctx, `
				SELECT t.id, t.name, t.task_type, t.state,
				       coalesce((SELECT array_agg(p.name ORDER BY p.name)
				                 FROM task_dependencies dep JOIN tasks p ON p.id = dep.parent_task_id
				                 WHERE dep.child_task_id = t.id), '{}'),
				       t.pending_parents, t.attempt_count, t.max_attempts, t.output,
				       (SELECT a.error_text FROM task_attempts a
				        WHERE a.task_id = t.id AND a.error_text IS NOT NULL
				        ORDER BY a.attempt_number DESC LIMIT 1),
				       t.run_after, t.started_at, t.finished_at
				FROM tasks t
				WHERE t.run_id = $1
				ORDER BY t.name`, id)
			if err != nil {
				return fmt.Errorf("tasks of run %s: %w", id, err)
			}
			d.Tasks, err = pgx.CollectRows(rows, func(row pgx.CollectableRow) (TaskView, error) {
				var v TaskView
				err := row.Scan(&v.ID, &v.Name, &v.Type, &v.State, &v.DependsOn, &v.PendingParents,
					&v.AttemptCount, &v.MaxAttempts, &v.Output, &v.LastError, &v.RunAfter, &v.StartedAt, &v.FinishedAt)
				return v, err
			})
			if err != nil {
				return fmt.Errorf("tasks of run %s: %w", id, err)
			}
			return nil
		})
	if err != nil {
		return RunDetail{}, err
	}
	return d, nil
}
