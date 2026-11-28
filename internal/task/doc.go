// Package task defines what task code looks like: the Handler signature, the
// Task value a handler receives, and the Registry that maps a task_type
// string (dag.TaskSpec.Type) to its handler.
//
// It is pure: no database, no network. A handler is a plain function, so it
// can be unit-tested by building a Task by hand and calling it. The worker
// (internal/worker) owns everything around the call: claiming, the timeout
// context, heartbeats, and turning the result into a state transition.
//
// Contract for handlers:
//
//   - Return (output, nil) on success. output is stored as the task's
//     output and handed to children as a parent output. nil means "no
//     output" (SQL NULL).
//   - Return a plain error for a failure that might succeed on retry
//     (timeouts, 5xx, connection resets). This is the default.
//   - Return retry.Permanent(err) when retrying cannot help (bad params, a
//     400, a missing resource). The task goes straight to FAILED.
//   - Honor ctx. The attempt's timeout and shutdown both arrive as ctx
//     cancellation; a handler that ignores it keeps running after the
//     worker has given up on it, possibly while another worker runs the
//     same task (a zombie).
//   - Side effects must be idempotent: an attempt can run more than once
//     (delivery is at least once). Task.IdempotencyKey is stable across
//     attempts; pass it to external systems that deduplicate.
//
// Typical use at worker startup:
//
//	reg := task.NewRegistry()
//	task.RegisterDemo(reg)
//	reg.Register("send_email", sendEmail)
//
// and per claimed task:
//
//	h, err := reg.Lookup(row.TaskType)
//	out, err := h(ctx, &task.Task{...})
package task
