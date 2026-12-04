package store

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// Read-only queries behind the dashboard (GET /runs, GET /cluster) and the
// cluster-wide metrics. None of them is used to make a decision.

// RunSummary is one row of the runs list.
type RunSummary struct {
	ID              uuid.UUID
	DefinitionID    uuid.UUID
	WorkflowName    string
	WorkflowVersion int
	State           RunState
	IdempotencyKey  string
	CreatedAt       time.Time
	FinishedAt      *time.Time
	// TaskCounts is the number of the run's tasks in each state. States
	// with no tasks are absent.
	TaskCounts map[TaskState]int
}

// RunCursor is a position in the runs list: the (created_at, id) of the
// last run of the previous page. The list is ordered by that pair,
// descending, so the next page is everything strictly below it.
type RunCursor struct {
	CreatedAt time.Time
	ID        uuid.UUID
}

// ListRunsParams filters and pages ListRuns.
type ListRunsParams struct {
	// State filters by run state. "" lists every state.
	State RunState
	// Limit is the page size, 1..MaxListLimit. Out-of-range values are
	// clamped.
	Limit int
	// After continues after this cursor. nil starts at the newest run.
	After *RunCursor
}

// Page-size bounds for ListRuns.
const (
	DefaultListLimit = 50
	MaxListLimit     = 200
)

// ListRuns returns a page of runs, newest first, and the cursor of the next
// page (nil when this is the last one).
//
// Keyset pagination, not OFFSET: each page is an index range scan on
// workflow_runs_created_idx starting at the cursor, so page 1000 costs the
// same as page 1, and runs created while a client pages don't shift the
// pages it hasn't read yet.
func (s *Store) ListRuns(ctx context.Context, p ListRunsParams) ([]RunSummary, *RunCursor, error) {
	limit := p.Limit
	switch {
	case limit <= 0:
		limit = DefaultListLimit
	case limit > MaxListLimit:
		limit = MaxListLimit
	}
	var state *string
	if p.State != "" {
		s := string(p.State)
		state = &s
	}
	var afterAt *time.Time
	var afterID *uuid.UUID
	if p.After != nil {
		afterAt, afterID = &p.After.CreatedAt, &p.After.ID
	}

	// Fetch one extra row to learn whether there is a next page.
	rows, err := s.pool.Query(ctx, `
		SELECT r.id, r.definition_id, d.name, d.version, r.state, coalesce(r.idempotency_key, ''),
		       r.created_at, r.finished_at,
		       (SELECT jsonb_object_agg(c.state, c.n)
		        FROM (SELECT state, count(*) AS n FROM tasks WHERE run_id = r.id GROUP BY state) c)
		FROM workflow_runs r JOIN workflow_definitions d ON d.id = r.definition_id
		WHERE ($1::text IS NULL OR r.state = $1)
		  AND ($2::timestamptz IS NULL OR (r.created_at, r.id) < ($2, $3::uuid))
		ORDER BY r.created_at DESC, r.id DESC
		LIMIT $4`, state, afterAt, afterID, limit+1)
	if err != nil {
		return nil, nil, fmt.Errorf("list runs: %w", err)
	}
	runs, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (RunSummary, error) {
		var r RunSummary
		err := row.Scan(&r.ID, &r.DefinitionID, &r.WorkflowName, &r.WorkflowVersion, &r.State, &r.IdempotencyKey,
			&r.CreatedAt, &r.FinishedAt, &r.TaskCounts)
		return r, err
	})
	if err != nil {
		return nil, nil, fmt.Errorf("list runs: %w", err)
	}
	if len(runs) <= limit {
		return runs, nil, nil
	}
	runs = runs[:limit]
	last := runs[limit-1]
	return runs, &RunCursor{CreatedAt: last.CreatedAt, ID: last.ID}, nil
}

// QueueDepth is a snapshot of the open (non-terminal) tasks.
type QueueDepth struct {
	// ByState counts open tasks per state; every open state is present.
	ByState map[TaskState]int
	// Claimable counts tasks a worker could claim right now: RUNNABLE, or
	// RETRY_WAIT whose backoff has elapsed.
	Claimable int
	// OldestClaimable is how long the longest-waiting claimable task has
	// been waiting (0 when none is). Growing means workers can't keep up.
	OldestClaimable time.Duration
	// OutboxPending counts outbox events not yet delivered.
	OutboxPending int
}

// GetQueueDepth counts open tasks by state.
//
// It reads only open tasks, but PENDING has no index of its own, so this is
// a scan of tasks. Fine at demo scale and for a scrape every few seconds;
// at real scale you would keep counters instead.
func (s *Store) GetQueueDepth(ctx context.Context) (QueueDepth, error) {
	q := QueueDepth{ByState: map[TaskState]int{
		TaskPending: 0, TaskRunnable: 0, TaskRunning: 0, TaskRetryWait: 0,
	}}
	rows, err := s.pool.Query(ctx, `
		SELECT state, count(*)
		FROM tasks
		WHERE state IN ('PENDING', 'RUNNABLE', 'RUNNING', 'RETRY_WAIT')
		GROUP BY state`)
	if err != nil {
		return QueueDepth{}, fmt.Errorf("queue depth: %w", err)
	}
	for rows.Next() {
		var st TaskState
		var n int
		if err := rows.Scan(&st, &n); err != nil {
			rows.Close()
			return QueueDepth{}, fmt.Errorf("queue depth: %w", err)
		}
		q.ByState[st] = n
	}
	if err := rows.Err(); err != nil {
		return QueueDepth{}, fmt.Errorf("queue depth: %w", err)
	}

	// Same predicate as the claim (and the partial index tasks_claim_idx).
	err = s.pool.QueryRow(ctx, `
		SELECT count(*), coalesce(max(now() - greatest(ready_at, run_after)), '0'::interval)
		FROM tasks
		WHERE state IN ('RUNNABLE', 'RETRY_WAIT') AND run_after <= now()`).
		Scan(&q.Claimable, &q.OldestClaimable)
	if err != nil {
		return QueueDepth{}, fmt.Errorf("queue depth: %w", err)
	}
	// Matches the partial index outbox_unsent_idx's predicate.
	if err := s.pool.QueryRow(ctx, `SELECT count(*) FROM outbox WHERE sent_at IS NULL`).Scan(&q.OutboxPending); err != nil {
		return QueueDepth{}, fmt.Errorf("outbox backlog: %w", err)
	}
	return q, nil
}

// NodeKind is a nodes.kind value.
type NodeKind string

const (
	NodeWorker    NodeKind = "worker"
	NodeScheduler NodeKind = "scheduler"
)

// NodePresence is what a process reports about itself every interval.
type NodePresence struct {
	ID   string
	Kind NodeKind
	// Capacity and InFlight are for workers; nil for schedulers.
	Capacity *int
	InFlight *int
}

// nodeRetention is how long a node that stopped reporting is kept.
const nodeRetention = time.Hour

// TouchNode records that a process is alive (upserting its nodes row) and
// deletes rows of processes not seen for an hour, so restarts with fresh
// node IDs don't pile up.
func (s *Store) TouchNode(ctx context.Context, p NodePresence) error {
	return WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `
			INSERT INTO nodes (id, kind, capacity, in_flight)
			VALUES ($1, $2, $3, $4)
			ON CONFLICT (id) DO UPDATE
			SET last_seen_at = now(), capacity = EXCLUDED.capacity, in_flight = EXCLUDED.in_flight,
			    stopped_at = NULL`,
			p.ID, string(p.Kind), p.Capacity, p.InFlight)
		if err != nil {
			return fmt.Errorf("touch node %s: %w", p.ID, translate(err))
		}
		if _, err := tx.Exec(ctx, `DELETE FROM nodes WHERE last_seen_at < now() - $1::interval`, nodeRetention); err != nil {
			return fmt.Errorf("prune nodes: %w", err)
		}
		return nil
	})
}

// StopNode marks a process as stopped (graceful shutdown).
func (s *Store) StopNode(ctx context.Context, id string) error {
	_, err := s.pool.Exec(ctx, `
		UPDATE nodes SET stopped_at = now(), last_seen_at = now(), in_flight = 0 WHERE id = $1`, id)
	if err != nil {
		return fmt.Errorf("stop node %s: %w", id, err)
	}
	return nil
}

// NodeStatus is a nodes row as the cluster view shows it.
type NodeStatus struct {
	ID         string
	Kind       NodeKind
	StartedAt  time.Time
	LastSeenAt time.Time
	StoppedAt  *time.Time
	Capacity   *int
	InFlight   *int
	// Alive: not stopped, and seen within the staleAfter given to
	// ListNodes, by the database clock.
	Alive bool
	// RunningTasks is how many tasks are RUNNING under this node's ID
	// according to the task rows (workers only). It can differ from
	// InFlight: a paused worker's tasks stay RUNNING until reaped.
	RunningTasks int
}

// ListNodes returns every process seen within the last hour, workers first,
// then by ID. A node is Alive if it reported within staleAfter and has not
// stopped.
func (s *Store) ListNodes(ctx context.Context, staleAfter time.Duration) ([]NodeStatus, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT n.id, n.kind, n.started_at, n.last_seen_at, n.stopped_at, n.capacity, n.in_flight,
		       n.stopped_at IS NULL AND n.last_seen_at > now() - $1::interval,
		       (SELECT count(*) FROM tasks t WHERE t.state = 'RUNNING' AND t.worker_id = n.id)
		FROM nodes n
		ORDER BY n.kind DESC, n.id`, staleAfter)
	if err != nil {
		return nil, fmt.Errorf("list nodes: %w", err)
	}
	nodes, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (NodeStatus, error) {
		var n NodeStatus
		err := row.Scan(&n.ID, &n.Kind, &n.StartedAt, &n.LastSeenAt, &n.StoppedAt, &n.Capacity, &n.InFlight,
			&n.Alive, &n.RunningTasks)
		return n, err
	})
	if err != nil {
		return nil, fmt.Errorf("list nodes: %w", err)
	}
	return nodes, nil
}
