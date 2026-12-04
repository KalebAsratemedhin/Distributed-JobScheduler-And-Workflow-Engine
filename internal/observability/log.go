package observability

import (
	"context"
	"io"
	"log/slog"
)

// NewLogger returns a JSON logger writing to w, tagged with component (api,
// worker, scheduler) and node_id, and makes it the slog default so stray
// slog calls get the same format and tags.
//
// Field names are the correlation contract, the same in every process:
//
//	component, node_id                 every line (this function)
//	run_id, task, task_id, type,
//	attempt, attempt_id, worker_id     every line about one task attempt
//	epoch                              every line about one leadership term
func NewLogger(w io.Writer, component, nodeID string, level slog.Level) *slog.Logger {
	l := slog.New(slog.NewJSONHandler(w, &slog.HandlerOptions{Level: level})).
		With("component", component, "node_id", nodeID)
	slog.SetDefault(l)
	return l
}

type loggerKey struct{}

// WithLogger returns a copy of ctx carrying l. The worker puts each task's
// tagged logger in the task's context, so code that only has the context
// (a helper deep inside a handler) still logs with the task's fields.
func WithLogger(ctx context.Context, l *slog.Logger) context.Context {
	return context.WithValue(ctx, loggerKey{}, l)
}

// Logger returns the logger WithLogger stored in ctx, or slog.Default().
func Logger(ctx context.Context) *slog.Logger {
	if l, ok := ctx.Value(loggerKey{}).(*slog.Logger); ok && l != nil {
		return l
	}
	return slog.Default()
}
