// Package scheduler holds the work that recovers and drives the system
// rather than running tasks.
//
// Phase 2: the Reaper (T7/T8), run by a single scheduler instance. Phase 3
// adds leader election so that several replicas can run, with only the
// leader reaping inside fenced transactions.
package scheduler
