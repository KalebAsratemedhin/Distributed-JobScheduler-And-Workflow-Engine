package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/dag"
)

// Run is one execution of a workflow definition.
type Run struct {
	ID             uuid.UUID
	DefinitionID   uuid.UUID
	State          RunState
	Input          json.RawMessage // nil when the run has no input
	IdempotencyKey string          // "" when the client sent none
	CreatedAt      time.Time
	FinishedAt     *time.Time
}

// CreateRunParams is the request to start a run.
type CreateRunParams struct {
	DefinitionID uuid.UUID

	// Input is optional run-level JSON input. Must be valid JSON if set.
	Input json.RawMessage

	// IdempotencyKey is optional. If a run with this key already exists, no
	// new run is created and the existing one is returned (transition T1),
	// so a client can safely retry a request whose response it never got.
	IdempotencyKey string
}

// ErrInvalid marks a request the client must fix (e.g. malformed JSON input).
var ErrInvalid = errors.New("invalid request")

// CreateRun starts a run of a stored definition. In one transaction it:
//
//  1. inserts the run (or finds the existing one by idempotency key),
//  2. inserts one task row per DAG node, with pending_parents = number of
//     dependencies, and state RUNNABLE (no parents) or PENDING (has parents),
//  3. inserts one task_dependencies row per edge,
//  4. writes a run.started outbox event (not on an idempotent replay: that
//     run already started, and its event was written then).
//
// One transaction means a crash at any point leaves either the whole run or
// nothing: never a run with missing tasks, or tasks with missing edges (a
// task whose edge is missing would never be promoted, or be promoted early).
//
// created is false when an existing run was returned for the idempotency key.
// Reusing a key with a different definition or input is ErrConflict: the key
// identifies one request, and returning a run for a different request would
// silently ignore what the client asked for.
//
// The definition must exist (ErrNotFound otherwise). Task types are not
// checked against the registry here; that is the caller's job.
func (s *Store) CreateRun(ctx context.Context, p CreateRunParams) (run Run, created bool, err error) {
	if len(p.Input) > 0 && !json.Valid(p.Input) {
		return Run{}, false, fmt.Errorf("%w: run input is not valid JSON", ErrInvalid)
	}
	// SQL NULL for "no input" and "no key". The ::jsonb cast in the queries
	// turns the string into jsonb.
	var input, key any
	if len(p.Input) > 0 {
		input = string(p.Input)
	}
	if p.IdempotencyKey != "" {
		key = p.IdempotencyKey
	}

	err = WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		wf, err := loadWorkflow(ctx, tx, p.DefinitionID)
		if err != nil {
			return err
		}

		// ON CONFLICT DO NOTHING + RETURNING returns no row when the key
		// already exists. If another transaction is inserting the same key
		// right now, this waits for it: on its commit we get the conflict,
		// on its rollback our insert goes through. Exactly one run per key.
		err = tx.QueryRow(ctx, `
			INSERT INTO workflow_runs (definition_id, input, idempotency_key)
			VALUES ($1, $2::jsonb, $3)
			ON CONFLICT ON CONSTRAINT workflow_runs_idempotency_key DO NOTHING
			RETURNING id, definition_id, state, input, coalesce(idempotency_key, ''), created_at, finished_at`,
			p.DefinitionID, input, key,
		).Scan(&run.ID, &run.DefinitionID, &run.State, &run.Input, &run.IdempotencyKey, &run.CreatedAt, &run.FinishedAt)
		if errors.Is(err, pgx.ErrNoRows) {
			run, err = existingRun(ctx, tx, p, input)
			return err
		}
		if err != nil {
			return fmt.Errorf("insert run: %w", translate(err))
		}
		created = true

		if err := insertTasks(ctx, tx, run.ID, wf); err != nil {
			return err
		}
		return emit(ctx, tx, EventRunStarted, runStartedEvent{
			RunID: run.ID, DefinitionID: run.DefinitionID, Workflow: wf.Name,
		})
	})
	if err != nil {
		return Run{}, false, err
	}
	return run, created, nil
}

// loadWorkflow reads the DAG of a definition.
func loadWorkflow(ctx context.Context, tx pgx.Tx, defID uuid.UUID) (*dag.Workflow, error) {
	var raw []byte
	err := tx.QueryRow(ctx, `SELECT dag FROM workflow_definitions WHERE id = $1`, defID).Scan(&raw)
	if err != nil {
		return nil, fmt.Errorf("load definition %s: %w", defID, translate(err))
	}
	var wf dag.Workflow
	if err := json.Unmarshal(raw, &wf); err != nil {
		return nil, fmt.Errorf("decode definition %s: %w", defID, err)
	}
	return &wf, nil
}

// existingRun returns the run that already holds p.IdempotencyKey, or
// ErrConflict if it was created by a different request.
func existingRun(ctx context.Context, tx pgx.Tx, p CreateRunParams, input any) (Run, error) {
	var r Run
	var sameRequest bool
	// jsonb equality ignores whitespace and key order, so {"a":1,"b":2}
	// and { "b": 2, "a": 1 } count as the same input.
	err := tx.QueryRow(ctx, `
		SELECT id, definition_id, state, input, idempotency_key, created_at, finished_at,
		       definition_id = $2 AND input IS NOT DISTINCT FROM $3::jsonb
		FROM workflow_runs
		WHERE idempotency_key = $1`,
		p.IdempotencyKey, p.DefinitionID, input,
	).Scan(&r.ID, &r.DefinitionID, &r.State, &r.Input, &r.IdempotencyKey, &r.CreatedAt, &r.FinishedAt, &sameRequest)
	if err != nil {
		// The conflicting row is committed (we waited for it), so not finding
		// it means it was deleted in between. Rare; let the client retry.
		return Run{}, fmt.Errorf("load run for idempotency key: %w", translate(err))
	}
	if !sameRequest {
		return Run{}, fmt.Errorf("%w: idempotency key %q was already used for a different request (run %s)",
			ErrConflict, p.IdempotencyKey, r.ID)
	}
	return r, nil
}

// insertTasks materializes the DAG of a new run: all tasks in one INSERT,
// all edges in another. unnest() turns parallel arrays into rows, so the
// cost is two round trips no matter how big the DAG is.
func insertTasks(ctx context.Context, tx pgx.Tx, runID uuid.UUID, wf *dag.Workflow) error {
	n := len(wf.Tasks)
	var (
		ids         = make([]uuid.UUID, n)
		names       = make([]string, n)
		types       = make([]string, n)
		pending     = make([]int32, n)
		params      = make([]*string, n) // nil -> SQL NULL
		maxAttempts = make([]int32, n)
		baseDelays  = make([]time.Duration, n)
		maxDelays   = make([]time.Duration, n)
		timeouts    = make([]time.Duration, n)
	)
	// IDs are generated here, not by the DB default, so edges can be built
	// from the name -> id map without reading the task rows back.
	idByName := make(map[string]uuid.UUID, n)
	for i, t := range wf.Tasks {
		ids[i] = uuid.New()
		idByName[t.Name] = ids[i]

		names[i] = t.Name
		types[i] = t.Type
		// Validate rejects duplicate dependencies, so this equals the number
		// of task_dependencies rows pointing at the task.
		pending[i] = int32(len(t.DependsOn))
		if len(t.Params) > 0 {
			s := string(t.Params)
			params[i] = &s
		}
		maxAttempts[i] = 1 // no policy: one attempt (retry.NoRetry)
		if r := t.Retry; r != nil {
			maxAttempts[i] = int32(r.MaxAttempts)
			baseDelays[i] = time.Duration(r.BaseDelay)
			maxDelays[i] = time.Duration(r.MaxDelay)
		}
		timeouts[i] = time.Duration(t.Timeout)
	}

	var parents, children []uuid.UUID
	for _, t := range wf.Tasks {
		for _, dep := range t.DependsOn {
			parent, ok := idByName[dep]
			if !ok {
				// Impossible for a definition stored by CreateDefinition.
				return fmt.Errorf("definition is corrupt: task %q depends on unknown task %q", t.Name, dep)
			}
			parents = append(parents, parent)
			children = append(children, idByName[t.Name])
		}
	}

	// The initial state is derived from pending_parents in SQL, right next
	// to the columns the tasks_pending_has_parents / tasks_ready_has_no_parents
	// constraints check.
	tag, err := tx.Exec(ctx, `
		INSERT INTO tasks (id, run_id, name, task_type, state, pending_parents,
		                   input, max_attempts, base_delay, max_delay, timeout)
		SELECT t.id, $1, t.name, t.type,
		       CASE WHEN t.pending = 0 THEN 'RUNNABLE' ELSE 'PENDING' END,
		       t.pending, t.params::jsonb, t.max_attempts, t.base_delay, t.max_delay, t.timeout
		FROM unnest($2::uuid[], $3::text[], $4::text[], $5::int[], $6::text[],
		            $7::int[], $8::interval[], $9::interval[], $10::interval[])
		     AS t(id, name, type, pending, params, max_attempts, base_delay, max_delay, timeout)`,
		runID, ids, names, types, pending, params, maxAttempts, baseDelays, maxDelays, timeouts)
	if err != nil {
		return fmt.Errorf("insert tasks: %w", translate(err))
	}
	if got := tag.RowsAffected(); got != int64(n) {
		return fmt.Errorf("insert tasks: inserted %d rows, want %d", got, n)
	}

	if len(parents) == 0 {
		return nil
	}
	tag, err = tx.Exec(ctx, `
		INSERT INTO task_dependencies (run_id, parent_task_id, child_task_id)
		SELECT $1, e.parent, e.child
		FROM unnest($2::uuid[], $3::uuid[]) AS e(parent, child)`,
		runID, parents, children)
	if err != nil {
		return fmt.Errorf("insert dependencies: %w", translate(err))
	}
	if got := tag.RowsAffected(); got != int64(len(parents)) {
		return fmt.Errorf("insert dependencies: inserted %d rows, want %d", got, len(parents))
	}
	return nil
}
