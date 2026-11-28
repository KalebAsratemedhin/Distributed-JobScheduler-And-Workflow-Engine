//go:build integration

package store_test

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/dag"
	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/store"
)

const lease = 30 * time.Second

// startRun stores wf and starts one run of it.
func startRun(t *testing.T, wf *dag.Workflow) (*pgxpool.Pool, *store.Store, store.Run) {
	t.Helper()
	pool, s, def := setup(t, wf)
	run := newRun(t, s, def)
	return pool, s, run
}

func newRun(t *testing.T, s *store.Store, def store.Definition) store.Run {
	t.Helper()
	run, _, err := s.CreateRun(context.Background(), store.CreateRunParams{DefinitionID: def.ID})
	if err != nil {
		t.Fatalf("CreateRun: %v", err)
	}
	return run
}

// claimAll claims every claimable task and indexes them by name.
func claimAll(t *testing.T, s *store.Store) map[string]store.ClaimedTask {
	t.Helper()
	claimed, err := s.Claim(context.Background(), "w1", 100, lease)
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}
	out := map[string]store.ClaimedTask{}
	for _, c := range claimed {
		out[c.Name] = c
	}
	return out
}

// claimNamed claims until every named task has been claimed, and returns
// everything claimed on the way. It polls for a short while because a task
// that just became claimable can be hidden for a moment: run_after <= now()
// uses the DB host's wall clock, which can step backwards (we have seen
// ~0.5s under load in a Colima VM). Tests that expect nothing to be
// claimable use claimAll instead.
func claimNamed(t *testing.T, s *store.Store, names ...string) map[string]store.ClaimedTask {
	t.Helper()
	out := map[string]store.ClaimedTask{}
	deadline := time.Now().Add(3 * time.Second)
	for {
		maps.Copy(out, claimAll(t, s))
		missing := false
		for _, n := range names {
			if _, ok := out[n]; !ok {
				missing = true
			}
		}
		if !missing {
			return out
		}
		if time.Now().After(deadline) {
			t.Fatalf("claimed %v, want %v", slices.Sorted(maps.Keys(out)), names)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func mustComplete(t *testing.T, s *store.Store, c store.ClaimedTask, output string) store.Outcome {
	t.Helper()
	var out json.RawMessage
	if output != "" {
		out = json.RawMessage(output)
	}
	o, err := s.Complete(context.Background(), c.ID, c.AttemptID, out)
	if err != nil {
		t.Fatalf("Complete %s: %v", c.Name, err)
	}
	return o
}

type attemptRow struct {
	Number    int
	Worker    string
	State     string
	ErrorText *string
	Finished  bool
}

func readAttempts(t *testing.T, pool *pgxpool.Pool, taskID uuid.UUID) []attemptRow {
	t.Helper()
	rows, err := pool.Query(context.Background(), `
		SELECT attempt_number, worker_id, state, error_text, finished_at IS NOT NULL
		FROM task_attempts WHERE task_id = $1 ORDER BY attempt_number`, taskID)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var out []attemptRow
	for rows.Next() {
		var a attemptRow
		if err := rows.Scan(&a.Number, &a.Worker, &a.State, &a.ErrorText, &a.Finished); err != nil {
			t.Fatal(err)
		}
		out = append(out, a)
	}
	return out
}

func runState(t *testing.T, pool *pgxpool.Pool, runID uuid.UUID) (string, bool) {
	t.Helper()
	var state string
	var finished bool
	if err := pool.QueryRow(context.Background(),
		`SELECT state, finished_at IS NOT NULL FROM workflow_runs WHERE id = $1`, runID).Scan(&state, &finished); err != nil {
		t.Fatal(err)
	}
	return state, finished
}

func assertStates(t *testing.T, pool *pgxpool.Pool, runID uuid.UUID, want map[string]string) {
	t.Helper()
	tasks := readTasks(t, pool, runID)
	for name, w := range want {
		if got := tasks[name].State; got != w {
			t.Errorf("task %s: state = %s, want %s", name, got, w)
		}
	}
}

// --- Claim (T2) ---

func TestClaimTakesOnlyRunnableTasks(t *testing.T) {
	pool, s, run := startRun(t, diamond("claim"))
	ctx := context.Background()

	before := time.Now()
	claimed, err := s.Claim(ctx, "worker-1", 10, lease)
	if err != nil {
		t.Fatal(err)
	}
	if len(claimed) != 1 || claimed[0].Name != "A" {
		t.Fatalf("claimed %v, want only A", claimed)
	}
	a := claimed[0]
	if a.Attempt != 1 || a.MaxAttempts != 1 || a.Timeout != 30*time.Second || a.AttemptID == uuid.Nil ||
		a.IdempotencyKey != run.ID.String()+":A" || a.RunID != run.ID || len(a.ParentOutputs) != 0 {
		t.Errorf("claimed task = %+v", a)
	}
	// The lease comes from the DB clock; allow for skew with the test host.
	if d := a.LeaseExpiresAt.Sub(before); d < lease-5*time.Second || d > lease+5*time.Second {
		t.Errorf("lease expires %s after claim, want about %s", d, lease)
	}

	var state, worker string
	var attemptCount int
	var current uuid.UUID
	if err := pool.QueryRow(ctx, `SELECT state, worker_id, attempt_count, current_attempt_id FROM tasks WHERE id = $1`,
		a.ID).Scan(&state, &worker, &attemptCount, &current); err != nil {
		t.Fatal(err)
	}
	if state != "RUNNING" || worker != "worker-1" || attemptCount != 1 || current != a.AttemptID {
		t.Errorf("task row: state=%s worker=%s attempt_count=%d current=%s", state, worker, attemptCount, current)
	}
	if got := readAttempts(t, pool, a.ID); len(got) != 1 || got[0] != (attemptRow{Number: 1, Worker: "worker-1", State: "RUNNING"}) {
		t.Errorf("attempts = %+v", got)
	}

	// Nothing else is claimable: A is RUNNING, the rest are PENDING.
	if more, err := s.Claim(ctx, "worker-2", 10, lease); err != nil || len(more) != 0 {
		t.Errorf("second claim = (%v, %v), want nothing", more, err)
	}
}

func TestClaimRespectsLimitAndRunAfter(t *testing.T) {
	wf := &dag.Workflow{Name: "wide", Tasks: []dag.TaskSpec{spec("a"), spec("b"), spec("c")}}
	pool, s, run := startRun(t, wf)
	ctx := context.Background()

	// Push c into the future: not claimable yet.
	if _, err := pool.Exec(ctx, `UPDATE tasks SET run_after = now() + interval '1 hour' WHERE run_id = $1 AND name = 'c'`, run.ID); err != nil {
		t.Fatal(err)
	}
	first, err := s.Claim(ctx, "w", 1, lease)
	if err != nil || len(first) != 1 {
		t.Fatalf("Claim(limit 1) = (%d tasks, %v), want 1", len(first), err)
	}
	rest, err := s.Claim(ctx, "w", 10, lease)
	if err != nil || len(rest) != 1 || rest[0].Name == "c" || rest[0].Name == first[0].Name {
		t.Fatalf("Claim = (%v, %v), want the one remaining task that isn't c", rest, err)
	}
}

// N workers claiming at once must never get the same task (SKIP LOCKED).
func TestClaimConcurrentNoDoubleClaim(t *testing.T) {
	const tasks, workers = 40, 8
	wf := &dag.Workflow{Name: "fanout"}
	for i := range tasks {
		wf.Tasks = append(wf.Tasks, spec(string(rune('A'+i/26))+string(rune('a'+i%26))))
	}
	_, s, _ := startRun(t, wf)

	var mu sync.Mutex
	seen := map[uuid.UUID]int{}
	claims := 0
	// Workers stop when every task has been claimed (or at the deadline),
	// not at their first empty claim: an empty claim can also mean "hidden
	// for a moment by a wall-clock step" (see claimNamed).
	deadline := time.Now().Add(5 * time.Second)
	var wg sync.WaitGroup
	for w := range workers {
		wg.Go(func() {
			for time.Now().Before(deadline) {
				got, err := s.Claim(context.Background(), "w"+string(rune('0'+w)), 3, lease)
				if err != nil {
					t.Errorf("Claim: %v", err)
					return
				}
				mu.Lock()
				for _, c := range got {
					seen[c.ID]++
					claims++
				}
				done := claims >= tasks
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
}

// --- Complete (T4) ---

func TestCompleteWalksDiamond(t *testing.T) {
	pool, s, run := startRun(t, diamond("walk"))

	a := claimNamed(t, s, "A")["A"]
	if o := mustComplete(t, s, a, `{"n":1}`); o.State != store.TaskSucceeded || o.Promoted != 2 || o.RunState != "" {
		t.Errorf("complete A = %+v, want 2 promoted, run open", o)
	}
	assertStates(t, pool, run.ID, map[string]string{"A": "SUCCEEDED", "B": "RUNNABLE", "C": "RUNNABLE", "D": "PENDING"})
	if got := readAttempts(t, pool, a.ID); got[0].State != "SUCCEEDED" || !got[0].Finished {
		t.Errorf("A's attempt = %+v, want SUCCEEDED and finished", got[0])
	}

	bc := claimNamed(t, s, "B", "C")
	b, c := bc["B"], bc["C"]
	if len(bc) != 2 || string(b.ParentOutputs["A"]) != `{"n": 1}` {
		t.Fatalf("claimed %v; B's parent outputs = %v", bc, b.ParentOutputs)
	}

	if o := mustComplete(t, s, b, `"b"`); o.Promoted != 0 {
		t.Errorf("complete B promoted %d, want 0 (D still waits on C)", o.Promoted)
	}
	if d := readTasks(t, pool, run.ID)["D"]; d.State != "PENDING" || d.PendingParents != 1 {
		t.Errorf("D after B = %+v, want PENDING/1", d)
	}
	if o := mustComplete(t, s, c, ``); o.Promoted != 1 {
		t.Errorf("complete C promoted %d, want 1", o.Promoted)
	}

	d := claimNamed(t, s, "D")["D"]
	if len(d.ParentOutputs) != 2 || string(d.ParentOutputs["B"]) != `"b"` || d.ParentOutputs["C"] != nil {
		t.Errorf("D's parent outputs = %v, want B=\"b\" and C=nil", d.ParentOutputs)
	}
	if o := mustComplete(t, s, d, `{}`); o.RunState != store.RunSucceeded {
		t.Errorf("complete D = %+v, want run SUCCEEDED", o)
	}
	if state, finished := runState(t, pool, run.ID); state != "SUCCEEDED" || !finished {
		t.Errorf("run = %s (finished %v), want SUCCEEDED", state, finished)
	}
}

// The race from the plan: B and C (both parents of D) finish at the same
// moment. D must end up RUNNABLE with pending_parents 0, promoted exactly once.
func TestCompleteConcurrentParentsPromoteOnce(t *testing.T) {
	pool, s, def := setup(t, diamond("race"))
	for range 15 {
		run := newRun(t, s, def)
		mustComplete(t, s, claimNamed(t, s, "A")["A"], "")
		bc := claimNamed(t, s, "B", "C")

		var wg sync.WaitGroup
		outcomes := make([]store.Outcome, 2)
		for i, name := range []string{"B", "C"} {
			wg.Go(func() {
				o, err := s.Complete(context.Background(), bc[name].ID, bc[name].AttemptID, nil)
				if err != nil {
					t.Errorf("Complete %s: %v", name, err)
				}
				outcomes[i] = o
			})
		}
		wg.Wait()

		if total := outcomes[0].Promoted + outcomes[1].Promoted; total != 1 {
			t.Errorf("D promoted %d times, want 1", total)
		}
		if d := readTasks(t, pool, run.ID)["D"]; d.State != "RUNNABLE" || d.PendingParents != 0 {
			t.Fatalf("D = %+v, want RUNNABLE/0", d)
		}
		mustComplete(t, s, claimNamed(t, s, "D")["D"], "")
	}
}

// The other race: the last two open tasks of a run finish at once. Exactly
// one of them must close the run (D6).
func TestConcurrentFinalTasksCloseRunOnce(t *testing.T) {
	wf := &dag.Workflow{Name: "pair", Tasks: []dag.TaskSpec{spec("x"), spec("y")}}
	pool, s, def := setup(t, wf)
	for range 15 {
		run := newRun(t, s, def)
		xy := claimNamed(t, s, "x", "y")

		var wg sync.WaitGroup
		outcomes := make([]store.Outcome, 2)
		for i, name := range []string{"x", "y"} {
			wg.Go(func() {
				o, err := s.Complete(context.Background(), xy[name].ID, xy[name].AttemptID, nil)
				if err != nil {
					t.Errorf("Complete %s: %v", name, err)
				}
				outcomes[i] = o
			})
		}
		wg.Wait()

		closers := 0
		for _, o := range outcomes {
			if o.RunState == store.RunSucceeded {
				closers++
			}
		}
		if closers != 1 {
			t.Errorf("%d transitions closed the run, want exactly 1 (%+v)", closers, outcomes)
		}
		if state, _ := runState(t, pool, run.ID); state != "SUCCEEDED" {
			t.Fatalf("run = %s, want SUCCEEDED", state)
		}
	}
}

func TestCompleteRejectsInvalidOutput(t *testing.T) {
	_, s, _ := startRun(t, diamond("badout"))
	a := claimNamed(t, s, "A")["A"]
	if _, err := s.Complete(context.Background(), a.ID, a.AttemptID, json.RawMessage(`{`)); !errors.Is(err, store.ErrInvalid) {
		t.Errorf("err = %v, want ErrInvalid", err)
	}
}

// --- Ownership: the 0-rows-affected case ---

func TestWrongAttemptLosesOwnership(t *testing.T) {
	pool, s, run := startRun(t, diamond("zombie"))
	ctx := context.Background()
	a := claimNamed(t, s, "A")["A"]
	stranger := uuid.New()

	if _, err := s.Complete(ctx, a.ID, stranger, nil); !errors.Is(err, store.ErrLostOwnership) {
		t.Errorf("Complete with wrong attempt: %v, want ErrLostOwnership", err)
	}
	if _, err := s.Fail(ctx, a.ID, stranger, "x", false); !errors.Is(err, store.ErrLostOwnership) {
		t.Errorf("Fail with wrong attempt: %v, want ErrLostOwnership", err)
	}
	if err := s.Release(ctx, a.ID, stranger); !errors.Is(err, store.ErrLostOwnership) {
		t.Errorf("Release with wrong attempt: %v, want ErrLostOwnership", err)
	}
	// Nothing changed: A is still RUNNING under its real attempt.
	assertStates(t, pool, run.ID, map[string]string{"A": "RUNNING", "B": "PENDING"})
	if got := readAttempts(t, pool, a.ID); len(got) != 1 || got[0].State != "RUNNING" {
		t.Errorf("attempts = %+v", got)
	}

	// The rightful owner finishes; a second report from the same attempt (a
	// retry after an ambiguous commit, say) is rejected, not applied twice.
	mustComplete(t, s, a, "")
	if _, err := s.Complete(ctx, a.ID, a.AttemptID, nil); !errors.Is(err, store.ErrLostOwnership) {
		t.Errorf("second Complete: %v, want ErrLostOwnership", err)
	}
	if b := readTasks(t, pool, run.ID)["D"]; b.PendingParents != 2 {
		t.Errorf("D pending_parents = %d, want 2 (children decremented once)", b.PendingParents)
	}

	// A stale attempt ID after a re-claim: the old attempt can't touch the new one.
	b := claimNamed(t, s, "B")["B"]
	if _, err := s.Fail(ctx, b.ID, a.AttemptID, "x", true); !errors.Is(err, store.ErrLostOwnership) {
		t.Errorf("Fail with another task's attempt: %v, want ErrLostOwnership", err)
	}
}

func TestUnknownTaskIsNotFound(t *testing.T) {
	s, ctx := newStore(t)
	if _, err := s.Complete(ctx, uuid.New(), uuid.New(), nil); !errors.Is(err, store.ErrNotFound) {
		t.Errorf("err = %v, want ErrNotFound", err)
	}
}

// --- Fail (T5, T6) ---

func TestFailRetriesThenFails(t *testing.T) {
	wf := &dag.Workflow{Name: "retry", Tasks: []dag.TaskSpec{spec("a"), spec("b", "a")}}
	wf.Tasks[0].Retry = &dag.RetryPolicy{MaxAttempts: 3, BaseDelay: dag.Duration(10 * time.Second), MaxDelay: dag.Duration(time.Minute)}
	pool, s, run := startRun(t, wf)
	ctx := context.Background()

	for attempt := 1; attempt <= 2; attempt++ {
		a := claimNamed(t, s, "a")["a"]
		if a.Attempt != attempt {
			t.Fatalf("claim %d: Attempt = %d", attempt, a.Attempt)
		}
		before := time.Now()
		o, err := s.Fail(ctx, a.ID, a.AttemptID, "boom", false)
		if err != nil {
			t.Fatal(err)
		}
		// Full jitter: run_after in [now, now + ceiling(attempt)], ceilings 10s then 20s.
		ceiling := 10 * time.Second << (attempt - 1)
		if o.State != store.TaskRetryWait || o.RetryAt.Before(before.Add(-5*time.Second)) || o.RetryAt.After(before.Add(ceiling+5*time.Second)) {
			t.Errorf("attempt %d: outcome %+v, want RETRY_WAIT within %s", attempt, o, ceiling)
		}
		assertStates(t, pool, run.ID, map[string]string{"a": "RETRY_WAIT", "b": "PENDING"})

		// Not claimable while run_after is in the future...
		if _, err := pool.Exec(ctx, `UPDATE tasks SET run_after = now() + interval '1 hour' WHERE id = $1`, a.ID); err != nil {
			t.Fatal(err)
		}
		if got := claimAll(t, s); len(got) != 0 {
			t.Fatalf("claimed %v before backoff elapsed", got)
		}
		// ...and claimable straight from RETRY_WAIT once it passes (D2).
		if _, err := pool.Exec(ctx, `UPDATE tasks SET run_after = now() - interval '1 second' WHERE id = $1`, a.ID); err != nil {
			t.Fatal(err)
		}
	}

	a := claimNamed(t, s, "a")["a"]
	o, err := s.Fail(ctx, a.ID, a.AttemptID, "boom 3", false)
	if err != nil {
		t.Fatal(err)
	}
	if o.State != store.TaskFailed || o.Skipped != 1 || o.RunState != store.RunFailed {
		t.Errorf("last attempt outcome = %+v, want FAILED, 1 skipped, run FAILED", o)
	}
	assertStates(t, pool, run.ID, map[string]string{"a": "FAILED", "b": "SKIPPED"})

	attempts := readAttempts(t, pool, a.ID)
	if len(attempts) != 3 {
		t.Fatalf("attempts = %+v, want 3", attempts)
	}
	for i, at := range attempts {
		if at.Number != i+1 || at.State != "FAILED" || at.ErrorText == nil || !at.Finished {
			t.Errorf("attempt %d = %+v", i+1, at)
		}
	}
	if *attempts[2].ErrorText != "boom 3" {
		t.Errorf("last error = %q", *attempts[2].ErrorText)
	}
}

func TestFailPermanentSkipsDescendants(t *testing.T) {
	// a -> b -> d, a -> c -> d, a -> e, plus an unrelated root x.
	wf := &dag.Workflow{Name: "skip", Tasks: []dag.TaskSpec{
		spec("a"), spec("b", "a"), spec("c", "a"), spec("d", "b", "c"), spec("e", "a"), spec("x"),
	}}
	wf.Tasks[0].Retry = &dag.RetryPolicy{MaxAttempts: 5, BaseDelay: dag.Duration(time.Second), MaxDelay: dag.Duration(time.Second)}
	pool, s, run := startRun(t, wf)
	ctx := context.Background()

	claimed := claimNamed(t, s, "a", "x")
	a, x := claimed["a"], claimed["x"]
	o, err := s.Fail(ctx, a.ID, a.AttemptID, "bad input", true)
	if err != nil {
		t.Fatal(err)
	}
	// Permanent wins over the 4 remaining attempts. d is reached twice but skipped once.
	if o.State != store.TaskFailed || o.Skipped != 4 || o.RunState != "" {
		t.Errorf("outcome = %+v, want FAILED, 4 skipped, run still open (x is running)", o)
	}
	assertStates(t, pool, run.ID, map[string]string{
		"a": "FAILED", "b": "SKIPPED", "c": "SKIPPED", "d": "SKIPPED", "e": "SKIPPED", "x": "RUNNING",
	})
	// SKIP leaves pending_parents alone (for re-drive).
	if d := readTasks(t, pool, run.ID)["d"]; d.PendingParents != 2 {
		t.Errorf("d pending_parents = %d, want 2", d.PendingParents)
	}

	if o := mustComplete(t, s, x, ""); o.RunState != store.RunFailed {
		t.Errorf("completing the last open task = %+v, want run FAILED", o)
	}
	if state, finished := runState(t, pool, run.ID); state != "FAILED" || !finished {
		t.Errorf("run = %s (finished %v), want FAILED", state, finished)
	}
}

// A child with one FAILED parent and one parent that later succeeds stays
// SKIPPED, but its count still tracks parents not yet SUCCEEDED.
func TestSkippedChildCountStillTracksParents(t *testing.T) {
	wf := &dag.Workflow{Name: "join", Tasks: []dag.TaskSpec{spec("p1"), spec("p2"), spec("c", "p1", "p2")}}
	pool, s, run := startRun(t, wf)
	ctx := context.Background()

	ps := claimNamed(t, s, "p1", "p2")
	if _, err := s.Fail(ctx, ps["p1"].ID, ps["p1"].AttemptID, "x", true); err != nil {
		t.Fatal(err)
	}
	o := mustComplete(t, s, ps["p2"], "")
	if o.Promoted != 0 || o.RunState != store.RunFailed {
		t.Errorf("complete p2 = %+v, want 0 promoted, run FAILED", o)
	}
	if c := readTasks(t, pool, run.ID)["c"]; c.State != "SKIPPED" || c.PendingParents != 1 {
		t.Errorf("c = %+v, want SKIPPED/1", c)
	}
}

// --- Release (T9) ---

func TestReleaseReturnsAttempt(t *testing.T) {
	pool, s, run := startRun(t, diamond("release"))
	ctx := context.Background()

	a := claimNamed(t, s, "A")["A"]
	if err := s.Release(ctx, a.ID, a.AttemptID); err != nil {
		t.Fatal(err)
	}
	assertStates(t, pool, run.ID, map[string]string{"A": "RUNNABLE"})

	again := claimNamed(t, s, "A")["A"]
	if again.Attempt != 1 || again.AttemptID == a.AttemptID {
		t.Errorf("re-claim = %+v, want Attempt 1 (release doesn't consume) and a new attempt ID", again)
	}
	attempts := readAttempts(t, pool, a.ID)
	if len(attempts) != 2 || attempts[0].State != "RELEASED" || attempts[1].Number != 2 || attempts[1].State != "RUNNING" {
		t.Errorf("attempts = %+v, want RELEASED #1 then RUNNING #2", attempts)
	}
}
