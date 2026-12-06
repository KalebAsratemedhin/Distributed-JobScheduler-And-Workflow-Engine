// Package chaos is the Phase 6 harness (design-plan §4.18): it proves the
// engine's guarantees under failure instead of hoping for them.
//
// A chaos run has four parts, each in its own file:
//
//   - workload.go: submits N runs of a mixed workflow (fan-out/fan-in,
//     sleep, flaky, ledger_write) with known expected effects, plus a
//     fast cron schedule, through the public API with idempotency keys.
//   - faults.go: a seeded fault injector that kills, stops, pauses and
//     partitions worker and scheduler containers (the current leader
//     included), and heals each fault after a random delay.
//   - invariants.go: SQL queries that return violations of each invariant.
//     An empty result is a pass.
//   - report.go: the summary, and the exit status.
//
// The harness only talks to the engine from the outside: the HTTP API,
// the Docker daemon and read-only SQL. It never calls engine code, so it
// tests what is deployed.
package chaos
