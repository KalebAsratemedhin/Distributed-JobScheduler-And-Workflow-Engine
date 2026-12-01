// Package outbox delivers the engine's events to the outside world
// (design-plan §4.10, implementation-plan Step 4.3).
//
// The dual-write problem: a transition commits in Postgres, then we POST a
// webhook. A crash between the two loses the event; doing it the other way
// round sends an event for a change that may roll back. There is no
// transaction that spans Postgres and someone else's HTTP server.
//
// The transactional outbox avoids it. The store writes each event into the
// outbox table *in the same transaction* as the change it reports, so "the
// change happened" and "the event exists" are one fact. This package then
// delivers it, separately:
//
//	Relay   picks unsent events (FOR UPDATE SKIP LOCKED), sends each one,
//	        marks it sent, and retries failures with backoff. It is
//	        at-least-once: a crash after sending but before marking sends
//	        the event again.
//	Sender  is how an event leaves: HTTPSender POSTs it to a webhook URL.
//	Sink    is a demo consumer (cmd/webhook-sink) that dedupes by event ID,
//	        which is what turns at-least-once delivery into effectively-once
//	        processing. Every consumer of these events has to do the same.
//
// Events are not delivered in order: retries and concurrent senders reorder
// them. Consumers that care use the payload (run_id, state), not arrival
// order.
package outbox
