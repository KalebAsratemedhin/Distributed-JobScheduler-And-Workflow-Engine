//go:build integration

package store_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/dag"
	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/store"
)

// failPermanently claims the named task and fails it with no retry.
func failPermanently(t *testing.T, s *store.Store, name string) store.ClaimedTask {
	t.Helper()
	c := claimNamed(t, s, name)[name]
	if _, err := s.Fail(context.Background(), c.ID, c.AttemptID, "boom", true); err != nil {
		t.Fatalf("Fail %s: %v", name, err)
	}
	return c
}

// T10 on a chain: a FAILED root comes back RUNNABLE with a fresh budget,
// its SKIPPED descendants back to PENDING, the run reopens, and the run
// then finishes normally.
func TestRedriveTask(t *testing.T) {
	ctx := context.Background()
	pool, s, run := startRun(t, &dag.Workflow{Name: "chain", Tasks: []dag.TaskSpec{
		spec("a"), spec("b", "a"), spec("c", "b"),
	}})
	a := failPermanently(t, s, "a")
	assertStates(t, pool, run.ID, map[string]string{"a": "FAILED", "b": "SKIPPED", "c": "SKIPPED"})
	if st, _ := runState(t, pool, run.ID); st != "FAILED" {
		t.Fatalf("run = %s, want FAILED", st)
	}

	rd, err := s.RedriveTask(ctx, a.ID)
	if err != nil {
		t.Fatalf("RedriveTask: %v", err)
	}
	if rd.Name != "a" || rd.RunID != run.ID || rd.Unskipped != 2 || !rd.RunReopened {
		t.Errorf("redrive = %+v, want a, 2 unskipped, reopened", rd)
	}
	assertStates(t, pool, run.ID, map[string]string{"a": "RUNNABLE", "b": "PENDING", "c": "PENDING"})
	if st, finished := runState(t, pool, run.ID); st != "RUNNING" || finished {
		t.Errorf("run = %s finished=%v, want RUNNING, not finished", st, finished)
	}

	// A second re-drive finds it no longer FAILED.
	if _, err := s.RedriveTask(ctx, a.ID); !errors.Is(err, store.ErrNotFailed) {
		t.Errorf("second redrive: err = %v, want ErrNotFailed", err)
	}
	if _, err := s.RedriveTask(ctx, uuid.New()); !errors.Is(err, store.ErrNotFound) {
		t.Errorf("unknown task: err = %v, want ErrNotFound", err)
	}

	// The fresh attempt is attempt 1 of the budget, attempt 2 overall.
	a2 := claimNamed(t, s, "a")["a"]
	if a2.Attempt != 1 {
		t.Errorf("attempt after redrive = %d, want 1 (fresh budget)", a2.Attempt)
	}
	mustComplete(t, s, a2, "")
	mustComplete(t, s, claimNamed(t, s, "b")["b"], "")
	o := mustComplete(t, s, claimNamed(t, s, "c")["c"], "")
	if o.RunState != store.RunSucceeded {
		t.Errorf("run state after last task = %q, want SUCCEEDED", o.RunState)
	}
	if got := readAttempts(t, pool, a.ID); len(got) != 2 || got[0].State != "FAILED" || got[1].Number != 2 {
		t.Errorf("attempts of a = %+v, want the FAILED one kept and a second", got)
	}
}

// A descendant shared with another FAILED task stays SKIPPED: put back to
// PENDING it could never be promoted, and the run could never finish.
func TestRedriveKeepsTasksBlockedByAnotherFailure(t *testing.T) {
	ctx := context.Background()
	// x and y are independent roots; z needs both; w needs only x.
	pool, s, run := startRun(t, &dag.Workflow{Name: "join", Tasks: []dag.TaskSpec{
		spec("x"), spec("y"), spec("z", "x", "y"), spec("w", "x"),
	}})
	roots := claimNamed(t, s, "x", "y")
	x := roots["x"]
	for _, c := range roots {
		if _, err := s.Fail(ctx, c.ID, c.AttemptID, "boom", true); err != nil {
			t.Fatal(err)
		}
	}
	assertStates(t, pool, run.ID, map[string]string{"x": "FAILED", "y": "FAILED", "z": "SKIPPED", "w": "SKIPPED"})

	rd, err := s.RedriveTask(ctx, x.ID)
	if err != nil {
		t.Fatalf("RedriveTask: %v", err)
	}
	if rd.Unskipped != 1 {
		t.Errorf("unskipped = %d, want 1 (only w)", rd.Unskipped)
	}
	assertStates(t, pool, run.ID, map[string]string{"x": "RUNNABLE", "y": "FAILED", "z": "SKIPPED", "w": "PENDING"})

	// Finishing x's branch closes the run again, as FAILED (y still is).
	mustComplete(t, s, claimNamed(t, s, "x")["x"], "")
	o := mustComplete(t, s, claimNamed(t, s, "w")["w"], "")
	if o.RunState != store.RunFailed {
		t.Errorf("run state = %q, want FAILED", o.RunState)
	}
}

// Re-driving while the run is still RUNNING (another branch busy) leaves
// the run alone.
func TestRedriveWhileRunStillRunning(t *testing.T) {
	ctx := context.Background()
	pool, s, run := startRun(t, &dag.Workflow{Name: "pair", Tasks: []dag.TaskSpec{spec("p"), spec("q")}})
	claimed := claimNamed(t, s, "p", "q")
	p := claimed["p"]
	if _, err := s.Fail(ctx, p.ID, p.AttemptID, "boom", true); err != nil {
		t.Fatal(err)
	}
	rd, err := s.RedriveTask(ctx, p.ID)
	if err != nil {
		t.Fatalf("RedriveTask: %v", err)
	}
	if rd.RunReopened {
		t.Error("run reported reopened, but it never closed")
	}
	if st, _ := runState(t, pool, run.ID); st != "RUNNING" {
		t.Errorf("run = %s, want RUNNING", st)
	}
}

func TestListRunsPagesAndFilters(t *testing.T) {
	ctx := context.Background()
	pool, s, def := setup(t, &dag.Workflow{Name: "one", Tasks: []dag.TaskSpec{spec("a")}})
	var ids []uuid.UUID
	for range 5 {
		ids = append(ids, newRun(t, s, def).ID)
	}
	// Same created_at for two runs: the id breaks the tie, and paging must
	// neither skip nor repeat one of them.
	if _, err := pool.Exec(ctx, `UPDATE workflow_runs SET created_at = (SELECT created_at FROM workflow_runs WHERE id = $1) WHERE id = $2`,
		ids[1], ids[2]); err != nil {
		t.Fatal(err)
	}

	seen := map[uuid.UUID]bool{}
	var cursor *store.RunCursor
	pages := 0
	for {
		runs, next, err := s.ListRuns(ctx, store.ListRunsParams{Limit: 2, After: cursor})
		if err != nil {
			t.Fatalf("ListRuns: %v", err)
		}
		pages++
		for i, r := range runs {
			if seen[r.ID] {
				t.Errorf("run %s listed twice", r.ID)
			}
			seen[r.ID] = true
			if r.WorkflowName != "one" || r.TaskCounts[store.TaskRunnable] != 1 {
				t.Errorf("summary = %+v", r)
			}
			if i > 0 && r.CreatedAt.After(runs[i-1].CreatedAt) {
				t.Error("not newest first")
			}
		}
		if next == nil {
			break
		}
		cursor = next
	}
	if len(seen) != 5 || pages != 3 {
		t.Errorf("saw %d runs in %d pages, want 5 in 3", len(seen), pages)
	}

	// Fail one run's only task: the run is FAILED, and the filter finds it.
	failPermanently(t, s, "a")
	failed, _, err := s.ListRuns(ctx, store.ListRunsParams{State: store.RunFailed})
	if err != nil {
		t.Fatal(err)
	}
	if len(failed) != 1 || failed[0].State != store.RunFailed || failed[0].TaskCounts[store.TaskFailed] != 1 {
		t.Errorf("FAILED filter = %+v, want one failed run", failed)
	}
}

// A promoted child's queue wait starts at its promotion, not at the run's
// creation (run_after keeps the creation time).
func TestClaimReportsQueueWaitFromPromotion(t *testing.T) {
	ctx := context.Background()
	pool, s, run := startRun(t, &dag.Workflow{Name: "chain", Tasks: []dag.TaskSpec{spec("a"), spec("b", "a")}})
	// Pretend the run was created an hour ago.
	if _, err := pool.Exec(ctx, `UPDATE tasks SET run_after = now() - interval '1 hour', ready_at = now() - interval '1 hour' WHERE run_id = $1`, run.ID); err != nil {
		t.Fatal(err)
	}
	a := claimNamed(t, s, "a")["a"]
	if a.QueueWait < 59*time.Minute {
		t.Errorf("root queue wait = %s, want about an hour", a.QueueWait)
	}
	mustComplete(t, s, a, "")
	b := claimNamed(t, s, "b")["b"]
	if b.QueueWait > 10*time.Second {
		t.Errorf("promoted child queue wait = %s, want about 0 (measured from promotion)", b.QueueWait)
	}
}

func TestQueueDepth(t *testing.T) {
	ctx := context.Background()
	_, s, _ := startRun(t, &dag.Workflow{Name: "w", Tasks: []dag.TaskSpec{spec("a"), spec("b"), spec("c", "a")}})
	claimNamed(t, s, "a")

	q, err := s.GetQueueDepth(ctx)
	if err != nil {
		t.Fatalf("GetQueueDepth: %v", err)
	}
	// claimNamed may have claimed b too.
	if q.ByState[store.TaskPending] != 1 || q.ByState[store.TaskRunning]+q.ByState[store.TaskRunnable] != 2 {
		t.Errorf("by state = %v", q.ByState)
	}
	if _, ok := q.ByState[store.TaskRetryWait]; !ok {
		t.Error("RETRY_WAIT missing: every open state should be present")
	}
	if q.Claimable != q.ByState[store.TaskRunnable] {
		t.Errorf("claimable = %d, want %d", q.Claimable, q.ByState[store.TaskRunnable])
	}
	if q.OutboxPending < 1 {
		t.Errorf("outbox pending = %d, want the run.started event", q.OutboxPending)
	}
}

func TestNodesPresence(t *testing.T) {
	ctx := context.Background()
	_, s, _ := startRun(t, &dag.Workflow{Name: "w", Tasks: []dag.TaskSpec{spec("a")}})
	capacity, inFlight := 4, 1
	if err := s.TouchNode(ctx, store.NodePresence{ID: "w1", Kind: store.NodeWorker, Capacity: &capacity, InFlight: &inFlight}); err != nil {
		t.Fatalf("TouchNode: %v", err)
	}
	if err := s.TouchNode(ctx, store.NodePresence{ID: "s1", Kind: store.NodeScheduler}); err != nil {
		t.Fatalf("TouchNode: %v", err)
	}
	claimNamed(t, s, "a") // claims as "w1"

	nodes, err := s.ListNodes(ctx, time.Minute)
	if err != nil {
		t.Fatalf("ListNodes: %v", err)
	}
	if len(nodes) != 2 || nodes[0].ID != "w1" || nodes[1].ID != "s1" {
		t.Fatalf("nodes = %+v, want w1 then s1", nodes)
	}
	if w := nodes[0]; !w.Alive || *w.Capacity != 4 || *w.InFlight != 1 || w.RunningTasks != 1 {
		t.Errorf("worker = %+v", w)
	}

	if err := s.StopNode(ctx, "s1"); err != nil {
		t.Fatal(err)
	}
	nodes, _ = s.ListNodes(ctx, time.Minute)
	if nodes[1].Alive || nodes[1].StoppedAt == nil {
		t.Errorf("stopped scheduler = %+v, want not alive", nodes[1])
	}
	// A touch after a stop (restart with the same ID) revives it.
	if err := s.TouchNode(ctx, store.NodePresence{ID: "s1", Kind: store.NodeScheduler}); err != nil {
		t.Fatal(err)
	}
	nodes, _ = s.ListNodes(ctx, time.Minute)
	if !nodes[1].Alive {
		t.Error("touched scheduler not alive")
	}
}

func TestGetRunIncludesAttempts(t *testing.T) {
	ctx := context.Background()
	_, s, run := startRun(t, &dag.Workflow{Name: "w", Tasks: []dag.TaskSpec{spec("a"), spec("b", "a")}})
	a := claimNamed(t, s, "a")["a"]

	d, err := s.GetRun(ctx, run.ID)
	if err != nil {
		t.Fatal(err)
	}
	ta := d.Tasks[0]
	if ta.Name != "a" || ta.WorkerID == nil || *ta.WorkerID != "w1" || ta.LeaseExpiresAt == nil {
		t.Errorf("running task = %+v, want worker and lease", ta)
	}
	if len(ta.Attempts) != 1 || ta.Attempts[0].ID != a.AttemptID || ta.Attempts[0].State != "RUNNING" {
		t.Errorf("attempts = %+v", ta.Attempts)
	}
	if d.AsOf.IsZero() {
		t.Error("AsOf not set")
	}

	mustComplete(t, s, a, "")
	d, _ = s.GetRun(ctx, run.ID)
	if ta := d.Tasks[0]; ta.WorkerID != nil || ta.Attempts[0].State != "SUCCEEDED" || ta.Attempts[0].FinishedAt == nil {
		t.Errorf("after completion = %+v", ta)
	}
	if tb := d.Tasks[1]; tb.Attempts == nil || len(tb.Attempts) != 0 {
		t.Errorf("unstarted task attempts = %#v, want empty, non-nil", tb.Attempts)
	}
}
