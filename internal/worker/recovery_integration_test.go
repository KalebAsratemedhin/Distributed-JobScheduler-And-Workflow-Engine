//go:build integration

package worker_test

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/dag"
	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/scheduler"
	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/store"
	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/task"
	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/testdb"
	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/worker"
)

// leaderFence makes the test the scheduler leader (a new term on every
// call) and returns the fence for it. Reaping is leader work.
func leaderFence(t *testing.T, s *store.Store) store.Fence {
	t.Helper()
	const holder = "test-leader"
	epoch, ok, err := s.AcquireLeadership(context.Background(), scheduler.SchedulerLease, holder, time.Hour)
	if err != nil || !ok {
		t.Fatalf("AcquireLeadership: %v, %v", ok, err)
	}
	return store.Fence{Name: scheduler.SchedulerLease, Holder: holder, Epoch: epoch}
}

// background runs fn(ctx) until the test ends.
func background(t *testing.T, fn func(ctx context.Context) error) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		if err := fn(ctx); err != nil {
			t.Errorf("background: %v", err)
		}
	}()
	t.Cleanup(func() { cancel(); <-done })
}

// Step 2.3 done-when: a worker claims a task and dies (it never heartbeats
// or reports). The reaper recovers the task once the lease expires and a
// live worker finishes the run.
func TestDeadWorkersTaskIsRecovered(t *testing.T) {
	pool := testdb.New(t)
	s := store.New(pool)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	wf := &dag.Workflow{Name: "recover", Tasks: []dag.TaskSpec{spec("a", "echo"), spec("b", "echo", "a")}}
	wf.Tasks[0].Retry = &dag.RetryPolicy{MaxAttempts: 3} // no backoff
	def, err := s.CreateDefinition(ctx, wf)
	if err != nil {
		t.Fatal(err)
	}
	run, _, err := s.CreateRun(ctx, store.CreateRunParams{DefinitionID: def.ID})
	if err != nil {
		t.Fatal(err)
	}

	// The doomed worker claims "a" with a short lease, then "crashes".
	claimed, err := s.Claim(ctx, "dead-worker", 10, 300*time.Millisecond)
	if err != nil || len(claimed) != 1 {
		t.Fatalf("dead worker claim = %v, %v", claimed, err)
	}

	reg := task.NewRegistry()
	task.RegisterDemo(reg)
	live := worker.New(s, reg, worker.Config{
		WorkerID: "live-worker", Concurrency: 2, Lease: 5 * time.Second, PollInterval: 20 * time.Millisecond,
	}, slog.New(slog.DiscardHandler))
	background(t, live.Run)
	reaper := scheduler.NewReaper(s, scheduler.ReaperConfig{Interval: 50 * time.Millisecond, TimeoutGrace: time.Minute},
		slog.New(slog.DiscardHandler))
	background(t, func(ctx context.Context) error { return reaper.Run(ctx, leaderFence(t, s)) })

	for {
		var state string
		if err := pool.QueryRow(ctx, `SELECT state FROM workflow_runs WHERE id = $1`, run.ID).Scan(&state); err != nil {
			t.Fatal(err)
		}
		if state == "SUCCEEDED" {
			break
		}
		if state != "RUNNING" {
			t.Fatalf("run = %s, want SUCCEEDED", state)
		}
		select {
		case <-ctx.Done():
			t.Fatal("run was not recovered in time")
		case <-time.After(20 * time.Millisecond):
		}
	}

	rows, err := pool.Query(ctx, `
		SELECT a.worker_id, a.state FROM task_attempts a
		WHERE a.task_id = $1 ORDER BY a.attempt_number`, claimed[0].ID)
	if err != nil {
		t.Fatal(err)
	}
	var history []string
	for rows.Next() {
		var w, st string
		if err := rows.Scan(&w, &st); err != nil {
			t.Fatal(err)
		}
		history = append(history, w+":"+st)
	}
	want := []string{"dead-worker:LEASE_EXPIRED", "live-worker:SUCCEEDED"}
	if len(history) != 2 || history[0] != want[0] || history[1] != want[1] {
		t.Errorf("attempts of a = %v, want %v", history, want)
	}
}

// A live worker whose task is taken back (as after a long pause) learns it
// from its next heartbeat and cancels the handler with ErrLeaseLost; it
// doesn't report.
func TestReapedTaskIsCancelledOnItsWorker(t *testing.T) {
	pool := testdb.New(t)
	s := store.New(pool)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	wf := &dag.Workflow{Name: "zombie", Tasks: []dag.TaskSpec{spec("a", "block")}}
	wf.Tasks[0].Timeout = dag.Duration(time.Hour)
	wf.Tasks[0].Retry = &dag.RetryPolicy{MaxAttempts: 3, BaseDelay: dag.Duration(time.Hour), MaxDelay: dag.Duration(time.Hour)}
	def, err := s.CreateDefinition(ctx, wf)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.CreateRun(ctx, store.CreateRunParams{DefinitionID: def.ID}); err != nil {
		t.Fatal(err)
	}

	started := make(chan struct{}, 1)
	causes := make(chan error, 1)
	reg := task.NewRegistry()
	reg.Register("block", func(ctx context.Context, _ *task.Task) (json.RawMessage, error) {
		started <- struct{}{}
		<-ctx.Done()
		causes <- context.Cause(ctx)
		return nil, ctx.Err()
	})
	e := worker.New(s, reg, worker.Config{
		WorkerID: "w", Concurrency: 1, Lease: 10 * time.Second, HeartbeatInterval: 100 * time.Millisecond,
		PollInterval: 20 * time.Millisecond,
	}, slog.New(slog.DiscardHandler))
	background(t, e.Run)

	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("task never started")
	}

	// Take the task away as the reaper would after the lease expired. The
	// worker's heartbeats can renew it between our two statements, so
	// repeat until the reaper wins.
	for reaped := false; !reaped; {
		if _, err := pool.Exec(ctx, `UPDATE tasks SET lease_expires_at = now() - interval '1 second' WHERE state = 'RUNNING'`); err != nil {
			t.Fatal(err)
		}
		got, err := s.ReapExpiredLeases(ctx, leaderFence(t, s), 10)
		if err != nil {
			t.Fatal(err)
		}
		reaped = len(got) == 1
	}

	select {
	case cause := <-causes:
		if !errors.Is(cause, worker.ErrLeaseLost) {
			t.Errorf("cause = %v, want ErrLeaseLost", cause)
		}
	case <-ctx.Done():
		t.Fatal("handler was not cancelled after the task was reaped")
	}
	if st := e.Stats(); st.LeasesLost != 1 || st.ZombieWritesRejected != 0 {
		t.Errorf("stats = %+v, want 1 lease lost and no write attempted", st)
	}
}
