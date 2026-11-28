package store

import (
	"github.com/jackc/pgx/v5/pgxpool"
)

// Store is the engine's handle on Postgres. It is safe for concurrent use.
type Store struct {
	pool *pgxpool.Pool
}

// New wraps an open pool (see Open). The caller owns the pool and closes it.
func New(pool *pgxpool.Pool) *Store {
	return &Store{pool: pool}
}

// RunState is a workflow_runs.state value. The set must match the
// workflow_runs_state_check constraint.
type RunState string

const (
	RunRunning   RunState = "RUNNING"
	RunSucceeded RunState = "SUCCEEDED"
	RunFailed    RunState = "FAILED"
)

// TaskState is a tasks.state value. The set must match the tasks_state_check
// constraint.
type TaskState string

const (
	TaskPending   TaskState = "PENDING"
	TaskRunnable  TaskState = "RUNNABLE"
	TaskRunning   TaskState = "RUNNING"
	TaskRetryWait TaskState = "RETRY_WAIT"
	TaskSucceeded TaskState = "SUCCEEDED"
	TaskFailed    TaskState = "FAILED"
	TaskSkipped   TaskState = "SKIPPED"
)

// Advisory lock namespaces: the first key of pg_advisory_xact_lock(int, int).
// Using a namespace keeps different kinds of locks from ever colliding.
const (
	lockNSDefinitionName int32 = 1
)
