//go:build integration

package worker_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"testing"
	"time"

	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/dag"
	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/ledger"
	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/scheduler"
	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/store"
	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/task"
	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/testdb"
	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/worker"
)

// The Phase 4 checkpoint, in process. A zombie worker claims a ledger task
// and stalls (a GC pause, docker pause) past its lease. The reaper takes the
// task back and a live worker runs and completes it. Then the zombie wakes
// up: its handler has written (or now writes) to the ledger, and it tries to
// report success.
//
// The engine side is the same for both task types: the zombie's report is
// rejected (its attempt no longer owns the task) and the run succeeds once.
// The ledger side is where they differ, and it can only differ there: the
// ledger is outside the engine's transactions, so nothing the engine does
// can take a write back.
//
//	ledger_write         1 row  (the key dedupes the second write)
//	ledger_write_unsafe  2 rows (one per attempt that reached the write)
//
// Both orderings of the zombie's write are covered: before it stalls (the
// write happened, the completion didn't), and after it wakes (it was paused
// just before the write and carries on as if nothing happened).
func TestCheckpointZombieLedgerWrite(t *testing.T) {
	for _, tc := range []struct {
		taskType string
		wantRows int
	}{
		{task.TypeLedgerWrite, 1},
		{task.TypeLedgerWriteUnsafe, 2},
	} {
		for _, writeLate := range []bool{false, true} {
			name := fmt.Sprintf("%s/write_before_pause", tc.taskType)
			if writeLate {
				name = fmt.Sprintf("%s/write_after_wake", tc.taskType)
			}
			t.Run(name, func(t *testing.T) {
				zombieLedgerScenario(t, tc.taskType, writeLate, tc.wantRows)
			})
		}
	}
}

func zombieLedgerScenario(t *testing.T, taskType string, writeLate bool, wantRows int) {
	pool := testdb.New(t)
	s := store.New(pool)
	l := ledger.New(pool)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	wf := &dag.Workflow{Name: "pay", Tasks: []dag.TaskSpec{spec("charge", taskType)}}
	wf.Tasks[0].Params = []byte(`{"account":"acct-1","amount":1000}`)
	wf.Tasks[0].Retry = &dag.RetryPolicy{MaxAttempts: 3} // no backoff
	def, err := s.CreateDefinition(ctx, wf)
	if err != nil {
		t.Fatal(err)
	}
	run, _, err := s.CreateRun(ctx, store.CreateRunParams{DefinitionID: def.ID})
	if err != nil {
		t.Fatal(err)
	}

	// The zombie: claims with a short lease and never heartbeats.
	claimed, err := s.Claim(ctx, "zombie", 1, 300*time.Millisecond)
	if err != nil || len(claimed) != 1 {
		t.Fatalf("zombie claim = %v, %v", claimed, err)
	}
	c := claimed[0]
	reg := task.NewRegistry()
	task.RegisterLedger(reg, l)
	handler, err := reg.Lookup(taskType)
	if err != nil {
		t.Fatal(err)
	}
	zombieWrite := func() {
		t.Helper()
		_, err := handler(ctx, &task.Task{
			RunID: c.RunID.String(), Name: c.Name, Type: c.Type, Attempt: c.Attempt,
			IdempotencyKey: c.IdempotencyKey, Input: c.Input,
		})
		if err != nil {
			t.Fatalf("zombie's handler: %v", err)
		}
	}
	if !writeLate {
		zombieWrite()
	}

	// ...the zombie is frozen. The cluster carries on without it.
	live := worker.New(s, reg, worker.Config{
		WorkerID: "live-worker", Concurrency: 1, Lease: 5 * time.Second, PollInterval: 20 * time.Millisecond,
	}, slog.New(slog.DiscardHandler))
	reaper := scheduler.NewReaper(s, scheduler.ReaperConfig{Interval: 50 * time.Millisecond, TimeoutGrace: time.Minute},
		slog.New(slog.DiscardHandler))
	stopCluster := make(chan struct{})
	clusterCtx, cancelCluster := context.WithCancel(ctx)
	go func() { _ = live.Run(clusterCtx); stopCluster <- struct{}{} }()
	go func() { _ = reaper.Run(clusterCtx, leaderFence(t, s)); stopCluster <- struct{}{} }()
	waitRunState(t, ctx, s, run, store.RunSucceeded)
	cancelCluster()
	<-stopCluster
	<-stopCluster

	// The zombie wakes up and carries on where it left off.
	if writeLate {
		zombieWrite()
	}
	_, err = s.Complete(ctx, c.ID, c.AttemptID, []byte(`{"from":"zombie"}`))
	if !errors.Is(err, store.ErrLostOwnership) {
		t.Fatalf("zombie's Complete = %v, want ErrLostOwnership", err)
	}

	// The engine: one success, by the live worker.
	var attempts []string
	rows, err := pool.Query(ctx, `
		SELECT worker_id || ':' || state FROM task_attempts WHERE task_id = $1 ORDER BY attempt_number`, c.ID)
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var a string
		if err := rows.Scan(&a); err != nil {
			t.Fatal(err)
		}
		attempts = append(attempts, a)
	}
	if want := []string{"zombie:LEASE_EXPIRED", "live-worker:SUCCEEDED"}; fmt.Sprint(attempts) != fmt.Sprint(want) {
		t.Errorf("attempts = %v, want %v", attempts, want)
	}

	// The ledger: the only place the two task types differ.
	var n int
	var total int64
	if err := pool.QueryRow(ctx, `SELECT count(*), coalesce(sum(amount), 0) FROM ledger WHERE task_key = $1`,
		c.IdempotencyKey).Scan(&n, &total); err != nil {
		t.Fatal(err)
	}
	if n != wantRows || total != int64(wantRows)*1000 {
		t.Errorf("ledger rows for the task = %d (total %d), want %d", n, total, wantRows)
	}
}

func waitRunState(t *testing.T, ctx context.Context, s *store.Store, run store.Run, want store.RunState) {
	t.Helper()
	for {
		d, err := s.GetRun(ctx, run.ID)
		if err != nil {
			t.Fatal(err)
		}
		if d.State == want {
			return
		}
		if d.State != store.RunRunning {
			t.Fatalf("run = %s, want %s", d.State, want)
		}
		select {
		case <-ctx.Done():
			t.Fatalf("run still %s, want %s", d.State, want)
		case <-time.After(20 * time.Millisecond):
		}
	}
}
