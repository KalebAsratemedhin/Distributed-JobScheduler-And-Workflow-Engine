// Package scheduler holds the work that recovers and drives the system
// rather than running tasks.
//
// Every scheduler replica runs an Elector. The one holding the leader_lease
// row runs LeaderWork for its term: the Reaper (T7/T8) and the cron Firer.
// Every write they make goes through store.WithLeaderTx, fenced by the
// term's epoch, so a leader that was paused past its lease can't write when
// it wakes up.
//
// LeaderWork also runs the outbox relay (package outbox), deliberately
// unfenced: see LeaderWork for why.
package scheduler
