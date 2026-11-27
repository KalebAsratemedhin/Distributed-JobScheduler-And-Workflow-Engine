// Package retry decides whether a failed task is retried and how long it
// waits first.
//
// It is pure: no database, no clock, no I/O. It does not sleep either. The
// caller turns the returned delay into a run_after timestamp in Postgres
// (run_after = now() + delay), so the wait survives crashes and no goroutine
// is parked for it.
//
// It is a leaf package with no imports from this project. The user-facing
// JSON shape lives in internal/dag (dag.RetryPolicy); callers convert it to a
// Policy.
//
// Attempt numbering is 1-based everywhere: attempt 1 is the first execution.
// "attempt" in this package always means the attempt that just failed.
//
// Typical use when an attempt fails:
//
//	switch {
//	case retry.IsPermanent(err) || !p.CanRetry(attempt):
//		// -> FAILED
//	default:
//		delay := p.Delay(attempt) // -> RETRY_WAIT, run_after = now() + delay
//	}
package retry
