package task

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"

	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/retry"
)

// Handler executes one attempt of a task. See the package doc for the
// contract (output, retryable vs permanent errors, ctx, idempotency).
//
// ctx is a separate argument, not a field of Task, following the Go
// convention that a context is passed explicitly and never stored.
type Handler func(ctx context.Context, t *Task) (json.RawMessage, error)

// Task is everything a handler knows about the attempt it is executing.
type Task struct {
	// RunID and Name identify the task (tasks.run_id, tasks.name).
	RunID string
	Name  string

	// Type is the task_type the handler was looked up by.
	Type string

	// Attempt is 1-based: 1 is the first execution.
	Attempt int

	// IdempotencyKey is stable across attempts of this task
	// ("<run_id>:<name>"). Pass it to external systems that deduplicate.
	IdempotencyKey string

	// Input is the task's params from the definition (dag.TaskSpec.Params).
	// nil when the definition has none.
	Input json.RawMessage

	// ParentOutputs maps each parent's task name to its output. A parent
	// that produced no output maps to nil. Empty for root tasks.
	ParentOutputs map[string]json.RawMessage

	// Logger is already tagged with the task's identity. May be nil in
	// tests; use Log, which never returns nil.
	Logger *slog.Logger
}

// Log returns t.Logger, or a logger that discards everything if it is nil,
// so handlers never need a nil check.
func (t *Task) Log() *slog.Logger {
	if t.Logger == nil {
		return slog.New(slog.DiscardHandler)
	}
	return t.Logger
}

// DecodeInput unmarshals t.Input into v, rejecting unknown fields so a typo
// in params fails loudly. Missing input leaves v unchanged (its defaults
// stand).
//
// A decode error is permanent: the params are fixed in the definition, so
// every retry would fail the same way.
func (t *Task) DecodeInput(v any) error {
	if len(t.Input) == 0 || string(t.Input) == "null" {
		return nil
	}
	if err := decodeStrict(t.Input, v); err != nil {
		return retry.Permanent(fmt.Errorf("task %s: invalid params: %w", t.Name, err))
	}
	return nil
}
