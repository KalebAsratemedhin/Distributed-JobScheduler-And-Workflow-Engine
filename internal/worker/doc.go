// Package worker runs tasks: claim, execute the handler, report the result.
//
// An Executor keeps up to Concurrency tasks running: whenever slots are
// free it claims that many (never more, since a claimed task holds a lease
// that blocks everyone else), runs each handler in its own goroutine, and
// reports the result through one store transition (Complete, Fail or
// Release). When nothing is claimable it waits PollInterval.
//
// How a handler's result maps to a transition:
//
//	returns (out, nil)              -> Complete (T4)
//	returns retry.Permanent(err)    -> Fail, permanent: FAILED (T6)
//	returns any other error         -> Fail, retryable: RETRY_WAIT or FAILED (T5/T6)
//	exceeds the task's timeout      -> retryable failure ("timed out after ...")
//	panics                          -> retryable failure with the stack (§4.15)
//	cancelled by shutdown           -> Release (T9): no attempt consumed
//	cancelled by lease loss         -> nothing: the task isn't ours any more
//	unknown task type               -> retryable failure (another worker may know it)
//
// Leases (T3, D9). One goroutine renews the leases of all in-flight tasks
// every HeartbeatInterval in a single UPDATE. A task the database didn't
// renew was taken back by the reaper, and its context is cancelled with
// ErrLeaseLost. When heartbeats fail (database unreachable), each task is
// cancelled once a whole lease has passed since its last successful renewal
// was sent, which is never later than the database's own expiry. So the
// worker gives a task up before anyone else can claim it.
//
// Shutdown (§4.16). Cancelling Run's context stops claiming. In-flight
// tasks get ShutdownGrace to finish, still heartbeating, and are then
// cancelled with ErrShuttingDown and released.
//
// Result reports retry transient database errors for up to 10s. A report
// rejected with store.ErrLostOwnership (a zombie write) is logged and
// counted, never fatal.
package worker
