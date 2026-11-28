// Package worker runs tasks: claim, execute the handler, report the result.
//
// Phase 1 is a single in-process executor (Executor). It keeps up to
// Concurrency tasks running: whenever slots are free it claims that many,
// runs each handler in its own goroutine, and reports the result through
// one store transition (Complete, Fail or Release). When nothing is
// claimable it waits PollInterval before asking again.
//
// How a handler's result maps to a transition:
//
//	returns (out, nil)              -> Complete (T4)
//	returns retry.Permanent(err)    -> Fail, permanent: FAILED (T6)
//	returns any other error         -> Fail, retryable: RETRY_WAIT or FAILED (T5/T6)
//	exceeds the task's timeout      -> retryable failure ("timed out after ...")
//	panics                          -> retryable failure with the stack (§4.15)
//	cancelled by worker shutdown    -> Release (T9): no attempt consumed
//	unknown task type               -> retryable failure (another worker may know it)
//
// Not here yet (later phases): heartbeats that extend the lease, and the
// reaper that recovers tasks whose worker died. Until then a task whose
// result can't be reported stays RUNNING.
package worker
