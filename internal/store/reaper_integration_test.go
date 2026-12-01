//go:build integration

package store_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/dag"
	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/store"
)

// noBackoff retries immediately, so a reaped task is claimable at once.
func noBackoff(attempts int) *dag.RetryPolicy {
	return &dag.RetryPolicy{MaxAttempts: attempts}
}

// expireLease makes a RUNNING task's lease look expired, as if its worker
// had stopped heartbeating a while ago.
func expireLease(t *testing.T, pool *pgxpool.Pool, taskID uuid.UUID) {
	t.Helper()
	tag, err := pool.Exec(context.Background(),
		`UPDATE tasks SET lease_expires_at = now() - interval '1 second' WHERE id = $1 AND state = 'RUNNING'`, taskID)
	if err != nil || tag.RowsAffected() != 1 {
		t.Fatalf("expire lease of %s: %v (%d rows)", taskID, err, tag.RowsAffected())
	}
}

func leaseExpiry(t *testing.T, pool *pgxpool.Pool, taskID uuid.UUID) time.Time {
	t.Helper()
	var exp time.Time
	if err := pool.QueryRow(context.Background(),
		`SELECT lease_expires_at FROM tasks WHERE id = $1`, taskID).Scan(&exp); err != nil {
		t.Fatal(err)
	}
	return exp
}

// leaderFence makes the test the scheduler leader (a new term on every
// call) and returns the fence for it. Reaping is leader work.
func leaderFence(t *testing.T, s *store.Store) store.Fence {
	t.Helper()
	const holder = "test-leader"
	epoch, ok, err := s.AcquireLeadership(context.Background(), leaderName, holder, time.Hour)
	if err != nil || !ok {
		t.Fatalf("AcquireLeadership: %v, %v", ok, err)
	}
	return store.Fence{Name: leaderName, Holder: holder, Epoch: epoch}
}

func reapExpired(t *testing.T, s *store.Store) []store.Reaped {
	t.Helper()
	reaped, err := s.ReapExpiredLeases(context.Background(), leaderFence(t, s), 100)
	if err != nil {
		t.Fatalf("ReapExpiredLeases: %v", err)
	}
	return reaped
}

// claimAs claims every claimable task for workerID, polling briefly (see
// claimNamed for why).
func claimAs(t *testing.T, s *store.Store, workerID, name string) store.ClaimedTask {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for {
		got, err := s.Claim(context.Background(), workerID, 100, lease)
		if err != nil {
			t.Fatalf("Claim: %v", err)
		}
		for _, c := range got {
			if c.Name == name {
				return c
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s never became claimable", name)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// --- Heartbeat (T3) ---

func TestHeartbeatRenewsOnlyOwnedLeases(t *testing.T) {
	pool, s, _ := startRun(t, &dag.Workflow{Name: "hb", Tasks: []dag.TaskSpec{spec("a"), spec("b")}})
	ctx := context.Background()
	got := claimNamed(t, s, "a", "b")
	a, b := got["a"], got["b"]
	before := leaseExpiry(t, pool, a.ID)

	renewed, err := s.Heartbeat(ctx, "w1", []store.Lease{
		{TaskID: a.ID, AttemptID: a.AttemptID},
		{TaskID: b.ID, AttemptID: uuid.New()}, // not b's attempt
		{TaskID: uuid.New(), AttemptID: uuid.New()},
	}, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if len(renewed) != 1 || renewed[0] != a.AttemptID {
		t.Errorf("renewed = %v, want only a's attempt", renewed)
	}
	if after := leaseExpiry(t, pool, a.ID); !after.After(before.Add(30 * time.Minute)) {
		t.Errorf("a's lease %v -> %v, want it extended by about an hour", before, after)
	}

	// Another worker can't renew w1's leases, even with the right IDs.
	renewed, err = s.Heartbeat(ctx, "w2", []store.Lease{{TaskID: b.ID, AttemptID: b.AttemptID}}, time.Hour)
	if err != nil || len(renewed) != 0 {
		t.Errorf("w2 renewed %v (err %v), want nothing", renewed, err)
	}

	// Nothing to renew is not an error.
	if renewed, err := s.Heartbeat(ctx, "w1", nil, time.Hour); err != nil || renewed != nil {
		t.Errorf("empty heartbeat = %v, %v", renewed, err)
	}

	// Once the task is done, its lease is gone and the heartbeat says so.
	mustComplete(t, s, a, "")
	renewed, err = s.Heartbeat(ctx, "w1", []store.Lease{{TaskID: a.ID, AttemptID: a.AttemptID}}, time.Hour)
	if err != nil || len(renewed) != 0 {
		t.Errorf("heartbeat after completion renewed %v (err %v)", renewed, err)
	}
}

// --- Reaper: lease expiry (T7) ---

// A dead worker's task is recovered: its attempt is LEASE_EXPIRED and
// counted (D3), the task retries, and the dead worker is fenced off.
func TestReapExpiredLeaseRetries(t *testing.T) {
	wf := &dag.Workflow{Name: "reap", Tasks: []dag.TaskSpec{spec("a"), spec("b", "a")}}
	wf.Tasks[0].Retry = noBackoff(3)
	pool, s, run := startRun(t, wf)
	ctx := context.Background()

	dead := claimNamed(t, s, "a")["a"]
	if got := reapExpired(t, s); len(got) != 0 {
		t.Fatalf("reaped %+v while the lease was live", got)
	}

	expireLease(t, pool, dead.ID)
	reaped := reapExpired(t, s)
	if len(reaped) != 1 {
		t.Fatalf("reaped %d tasks, want 1", len(reaped))
	}
	r := reaped[0]
	if r.TaskID != dead.ID || r.AttemptID != dead.AttemptID || r.WorkerID != "w1" ||
		r.Reason != store.ReapLeaseExpired || r.Outcome.State != store.TaskRetryWait {
		t.Errorf("reaped = %+v", r)
	}
	assertStates(t, pool, run.ID, map[string]string{"a": "RETRY_WAIT", "b": "PENDING"})
	at := readAttempts(t, pool, dead.ID)
	if len(at) != 1 || at[0].State != "LEASE_EXPIRED" || !at[0].Finished ||
		at[0].ErrorText == nil || !strings.Contains(*at[0].ErrorText, "w1") {
		t.Errorf("attempts = %+v, want one LEASE_EXPIRED naming w1", at)
	}

	// Reaping again finds nothing: the scan is idempotent.
	if got := reapExpired(t, s); len(got) != 0 {
		t.Errorf("second sweep reaped %+v", got)
	}

	// The next claim is attempt 2: the expired attempt used up one (D3).
	next := claimAs(t, s, "w2", "a")
	if next.Attempt != 2 || next.AttemptID == dead.AttemptID {
		t.Errorf("reclaim = attempt %d (%s), want attempt 2 with a new ID", next.Attempt, next.AttemptID)
	}
	// The dead worker coming back can't heartbeat or report.
	if renewed, _ := s.Heartbeat(ctx, "w1", []store.Lease{{TaskID: dead.ID, AttemptID: dead.AttemptID}}, lease); len(renewed) != 0 {
		t.Error("the old attempt renewed its lease")
	}
	if _, err := s.Complete(ctx, dead.ID, dead.AttemptID, nil); !errors.Is(err, store.ErrLostOwnership) {
		t.Errorf("old attempt Complete: %v, want ErrLostOwnership", err)
	}
}

// With no attempts left, an expired lease fails the task and skips its
// descendants, closing the run.
func TestReapExpiredLeaseOnLastAttemptFails(t *testing.T) {
	pool, s, run := startRun(t, diamond("reap-last"))
	a := claimNamed(t, s, "A")["A"]
	expireLease(t, pool, a.ID)

	reaped := reapExpired(t, s)
	if len(reaped) != 1 {
		t.Fatalf("reaped %d, want 1", len(reaped))
	}
	o := reaped[0].Outcome
	if o.State != store.TaskFailed || o.Skipped != 3 || o.RunState != store.RunFailed {
		t.Errorf("outcome = %+v, want FAILED, 3 skipped, run FAILED", o)
	}
	assertStates(t, pool, run.ID, map[string]string{"A": "FAILED", "B": "SKIPPED", "C": "SKIPPED", "D": "SKIPPED"})
	if at := readAttempts(t, pool, a.ID); len(at) != 1 || at[0].State != "LEASE_EXPIRED" {
		t.Errorf("attempts = %+v", at)
	}
}

// A worker that reports after its lease expired, but before the reaper got
// there, still owns the task: the report wins and the reaper finds nothing.
func TestLateReportBeforeReapWins(t *testing.T) {
	pool, s, run := startRun(t, &dag.Workflow{Name: "late", Tasks: []dag.TaskSpec{spec("a")}})
	a := claimNamed(t, s, "a")["a"]
	expireLease(t, pool, a.ID)

	mustComplete(t, s, a, `{"late":true}`)
	if got := reapExpired(t, s); len(got) != 0 {
		t.Errorf("reaped %+v after the report landed", got)
	}
	if state, _ := runState(t, pool, run.ID); state != "SUCCEEDED" {
		t.Errorf("run = %s, want SUCCEEDED", state)
	}
}

// The batch limit caps one call; the rest is left for the next.
func TestReapExpiredLeasesRespectsLimit(t *testing.T) {
	pool, s, _ := startRun(t, &dag.Workflow{Name: "batch", Tasks: []dag.TaskSpec{spec("a"), spec("b"), spec("c")}})
	for _, c := range claimNamed(t, s, "a", "b", "c") {
		expireLease(t, pool, c.ID)
	}
	ctx := context.Background()
	first, err := s.ReapExpiredLeases(ctx, leaderFence(t, s), 2)
	if err != nil || len(first) != 2 {
		t.Fatalf("first batch = %d (err %v), want 2", len(first), err)
	}
	rest, err := s.ReapExpiredLeases(ctx, leaderFence(t, s), 2)
	if err != nil || len(rest) != 1 {
		t.Fatalf("second batch = %d (err %v), want 1", len(rest), err)
	}
	if none, _ := s.ReapExpiredLeases(ctx, leaderFence(t, s), 0); none != nil {
		t.Errorf("limit 0 reaped %v", none)
	}
}

// --- Reaper: execution-timeout backstop (T8) ---

// A handler that ignores its context keeps heartbeating forever. Far past
// its timeout, the backstop fails it outright, even with attempts left.
func TestReapTimedOutFailsHungTask(t *testing.T) {
	wf := &dag.Workflow{Name: "hung", Tasks: []dag.TaskSpec{spec("a"), spec("b", "a")}}
	wf.Tasks[0].Retry = noBackoff(5)
	wf.Tasks[0].Timeout = dag.Duration(time.Minute)
	pool, s, run := startRun(t, wf)
	ctx := context.Background()
	a := claimNamed(t, s, "a")["a"]

	// Within timeout + grace: left alone.
	if got, err := s.ReapTimedOut(ctx, leaderFence(t, s), time.Minute, 100); err != nil || len(got) != 0 {
		t.Fatalf("reaped %+v (err %v) before the timeout", got, err)
	}

	// Started 3 minutes ago, still heartbeating: timeout 1m + grace 1m passed.
	if _, err := pool.Exec(ctx, `UPDATE tasks SET started_at = now() - interval '3 minutes' WHERE id = $1`, a.ID); err != nil {
		t.Fatal(err)
	}
	if got, _ := s.ReapTimedOut(ctx, leaderFence(t, s), 5*time.Minute, 100); len(got) != 0 {
		t.Fatalf("reaped %+v inside the grace period", got)
	}
	reaped, err := s.ReapTimedOut(ctx, leaderFence(t, s), time.Minute, 100)
	if err != nil || len(reaped) != 1 {
		t.Fatalf("reaped %d (err %v), want 1", len(reaped), err)
	}
	if o := reaped[0].Outcome; reaped[0].Reason != store.ReapTimedOut || o.State != store.TaskFailed || o.RunState != store.RunFailed {
		t.Errorf("reaped = %+v, want FAILED and the run closed", reaped[0])
	}
	assertStates(t, pool, run.ID, map[string]string{"a": "FAILED", "b": "SKIPPED"})
	at := readAttempts(t, pool, a.ID)
	if len(at) != 1 || at[0].State != "FAILED" || at[0].ErrorText == nil || !strings.Contains(*at[0].ErrorText, "timeout") {
		t.Errorf("attempts = %+v, want one FAILED mentioning the timeout", at)
	}
	// The hung worker's next heartbeat tells it to stop.
	if renewed, _ := s.Heartbeat(ctx, "w1", []store.Lease{{TaskID: a.ID, AttemptID: a.AttemptID}}, lease); len(renewed) != 0 {
		t.Error("heartbeat renewed a task the backstop failed")
	}
}

// --- Step 2.7: concurrency ---

// Worker A claims, its lease expires, the reaper recovers the task, worker
// B claims it. When A wakes up and reports success, it is rejected, and B's
// result is the one recorded.
func TestZombieReportLosesToNewOwner(t *testing.T) {
	wf := &dag.Workflow{Name: "zombie", Tasks: []dag.TaskSpec{spec("a")}}
	wf.Tasks[0].Retry = noBackoff(3)
	pool, s, run := startRun(t, wf)
	ctx := context.Background()

	a := claimAs(t, s, "worker-A", "a")
	expireLease(t, pool, a.ID) // A is paused past its lease
	if got := reapExpired(t, s); len(got) != 1 {
		t.Fatalf("reaped %d, want 1", len(got))
	}
	b := claimAs(t, s, "worker-B", "a")

	// A wakes up and reports: rejected, nothing written.
	if _, err := s.Complete(ctx, a.ID, a.AttemptID, json.RawMessage(`{"by":"A"}`)); !errors.Is(err, store.ErrLostOwnership) {
		t.Fatalf("A's Complete: %v, want ErrLostOwnership", err)
	}
	if _, err := s.Fail(ctx, a.ID, a.AttemptID, "A", false); !errors.Is(err, store.ErrLostOwnership) {
		t.Fatalf("A's Fail: %v, want ErrLostOwnership", err)
	}
	assertStates(t, pool, run.ID, map[string]string{"a": "RUNNING"})

	// B's result wins.
	mustComplete(t, s, b, `{"by":"B"}`)
	var out string
	if err := pool.QueryRow(ctx, `SELECT output::text FROM tasks WHERE id = $1`, a.ID).Scan(&out); err != nil {
		t.Fatal(err)
	}
	if out != `{"by": "B"}` {
		t.Errorf("output = %s, want B's", out)
	}
	at := readAttempts(t, pool, a.ID)
	if len(at) != 2 || at[0].Worker != "worker-A" || at[0].State != "LEASE_EXPIRED" ||
		at[1].Worker != "worker-B" || at[1].State != "SUCCEEDED" {
		t.Errorf("attempts = %+v, want A LEASE_EXPIRED then B SUCCEEDED", at)
	}
}

// 500 runnable tasks, 20 workers claiming (and completing) concurrently:
// every task is claimed exactly once, and the run closes exactly once.
func TestClaimExactlyOnceUnderContention(t *testing.T) {
	const tasks, workers = 500, 20
	wf := &dag.Workflow{Name: "wide"}
	for i := range tasks {
		wf.Tasks = append(wf.Tasks, spec(fmt.Sprintf("t%03d", i)))
	}
	pool, s, run := startRun(t, wf)
	ctx := context.Background()

	var mu sync.Mutex
	seen := map[uuid.UUID]int{}
	runClosed := 0
	total := 0
	deadline := time.Now().Add(60 * time.Second)
	var wg sync.WaitGroup
	for w := range workers {
		wg.Go(func() {
			id := fmt.Sprintf("w%02d", w)
			for time.Now().Before(deadline) {
				got, err := s.Claim(ctx, id, 5, lease)
				if err != nil {
					t.Errorf("%s: Claim: %v", id, err)
					return
				}
				for _, c := range got {
					o, err := s.Complete(ctx, c.ID, c.AttemptID, nil)
					if err != nil {
						t.Errorf("%s: Complete %s: %v", id, c.Name, err)
						return
					}
					mu.Lock()
					seen[c.ID]++
					total++
					if o.RunState != "" {
						runClosed++
					}
					mu.Unlock()
				}
				mu.Lock()
				done := total >= tasks
				mu.Unlock()
				if done {
					return
				}
				if len(got) == 0 {
					time.Sleep(5 * time.Millisecond)
				}
			}
		})
	}
	wg.Wait()

	if len(seen) != tasks {
		t.Errorf("claimed %d distinct tasks, want %d", len(seen), tasks)
	}
	for id, n := range seen {
		if n != 1 {
			t.Errorf("task %s claimed %d times", id, n)
		}
	}
	if runClosed != 1 {
		t.Errorf("run closed %d times, want exactly once", runClosed)
	}
	if state, _ := runState(t, pool, run.ID); state != "SUCCEEDED" {
		t.Errorf("run = %s, want SUCCEEDED", state)
	}
	var attempts int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM task_attempts`).Scan(&attempts); err != nil {
		t.Fatal(err)
	}
	if attempts != tasks {
		t.Errorf("%d attempt rows, want %d", attempts, tasks)
	}
}
