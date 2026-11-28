//go:build integration

package worker_test

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/dag"
	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/store"
	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/task"
	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/testdb"
	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/worker"
)

func spec(name, typ string, deps ...string) dag.TaskSpec {
	return dag.TaskSpec{Name: name, Type: typ, DependsOn: deps, Timeout: dag.Duration(5 * time.Second)}
}

// runToCompletion stores wf, starts a run, and runs an executor until the
// run is finished. It returns the run's final state.
func runToCompletion(t *testing.T, pool *pgxpool.Pool, reg *task.Registry, wf *dag.Workflow) (uuid.UUID, string) {
	t.Helper()
	s := store.New(pool)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	def, err := s.CreateDefinition(ctx, wf)
	if err != nil {
		t.Fatal(err)
	}
	run, _, err := s.CreateRun(ctx, store.CreateRunParams{DefinitionID: def.ID})
	if err != nil {
		t.Fatal(err)
	}

	e := worker.New(s, reg, worker.Config{
		WorkerID: "it-worker", Concurrency: 4, Lease: time.Minute, PollInterval: 10 * time.Millisecond,
	}, slog.New(slog.DiscardHandler))
	execCtx, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- e.Run(execCtx) }()
	defer func() { stop(); <-done }()

	for {
		var state string
		if err := pool.QueryRow(ctx, `SELECT state FROM workflow_runs WHERE id = $1`, run.ID).Scan(&state); err != nil {
			t.Fatal(err)
		}
		if state != "RUNNING" {
			return run.ID, state
		}
		select {
		case <-ctx.Done():
			t.Fatal("run did not finish in time")
		case <-time.After(10 * time.Millisecond):
		}
	}
}

func states(t *testing.T, pool *pgxpool.Pool, runID uuid.UUID) map[string]string {
	t.Helper()
	rows, err := pool.Query(context.Background(), `SELECT name, state FROM tasks WHERE run_id = $1`, runID)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	out := map[string]string{}
	for rows.Next() {
		var n, s string
		if err := rows.Scan(&n, &s); err != nil {
			t.Fatal(err)
		}
		out[n] = s
	}
	return out
}

// Phase 1 checkpoint, part 1: a 5-task DAG with a flaky task completes, and
// task_attempts shows the retries. The flaky handler here fails its first
// two attempts deterministically.
func TestCheckpointFlakyDAGCompletes(t *testing.T) {
	pool := testdb.New(t)
	reg := task.NewRegistry()
	task.RegisterDemo(reg)
	reg.Register("fail_twice", func(_ context.Context, tk *task.Task) (json.RawMessage, error) {
		if tk.Attempt <= 2 {
			return nil, errors.New("transient")
		}
		return json.Marshal(map[string]any{"attempt": tk.Attempt, "parents": len(tk.ParentOutputs)})
	})

	// extract -> (clean, flaky) -> load -> report
	wf := &dag.Workflow{Name: "checkpoint", Tasks: []dag.TaskSpec{
		spec("extract", "echo"),
		spec("clean", "sleep", "extract"),
		spec("flaky", "fail_twice", "extract"),
		spec("load", "echo", "clean", "flaky"),
		spec("report", "echo", "load"),
	}}
	wf.Tasks[0].Params = json.RawMessage(`{"rows": 3}`)
	wf.Tasks[1].Params = json.RawMessage(`{"duration": "20ms"}`)
	wf.Tasks[2].Retry = &dag.RetryPolicy{
		MaxAttempts: 5, BaseDelay: dag.Duration(50 * time.Millisecond), MaxDelay: dag.Duration(time.Second),
	}

	runID, state := runToCompletion(t, pool, reg, wf)
	if state != "SUCCEEDED" {
		t.Fatalf("run = %s, want SUCCEEDED; tasks: %v", state, states(t, pool, runID))
	}

	rows, err := pool.Query(t.Context(), `
		SELECT a.attempt_number, a.state, coalesce(a.error_text, '')
		FROM task_attempts a JOIN tasks t ON t.id = a.task_id
		WHERE t.run_id = $1 AND t.name = 'flaky'
		ORDER BY a.attempt_number`, runID)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var got []string
	for rows.Next() {
		var n int
		var s, e string
		if err := rows.Scan(&n, &s, &e); err != nil {
			t.Fatal(err)
		}
		got = append(got, s+":"+e)
	}
	want := []string{"FAILED:transient", "FAILED:transient", "SUCCEEDED:"}
	if len(got) != len(want) {
		t.Fatalf("flaky attempts = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("attempt %d = %s, want %s", i+1, got[i], want[i])
		}
	}

	var out string
	if err := pool.QueryRow(t.Context(), `SELECT output::text FROM tasks WHERE run_id = $1 AND name = 'flaky'`, runID).Scan(&out); err != nil {
		t.Fatal(err)
	}
	if out != `{"attempt": 3, "parents": 1}` {
		t.Errorf("flaky output = %s", out)
	}
}

// Phase 1 checkpoint, part 2: a permanent failure ends the run FAILED with
// every descendant SKIPPED, while unrelated branches still run.
func TestCheckpointPermanentFailureSkipsDescendants(t *testing.T) {
	pool := testdb.New(t)
	reg := task.NewRegistry()
	task.RegisterDemo(reg)

	wf := &dag.Workflow{Name: "doomed", Tasks: []dag.TaskSpec{
		spec("start", "echo"),
		spec("bad", "always_fail_permanent", "start"),
		spec("after_bad", "echo", "bad"),
		spec("way_after", "echo", "after_bad"),
		spec("side", "echo", "start"),
	}}
	wf.Tasks[1].Retry = &dag.RetryPolicy{MaxAttempts: 5, BaseDelay: dag.Duration(time.Millisecond), MaxDelay: dag.Duration(time.Millisecond)}

	runID, state := runToCompletion(t, pool, reg, wf)
	if state != "FAILED" {
		t.Fatalf("run = %s, want FAILED", state)
	}
	want := map[string]string{
		"start": "SUCCEEDED", "bad": "FAILED", "after_bad": "SKIPPED", "way_after": "SKIPPED", "side": "SUCCEEDED",
	}
	got := states(t, pool, runID)
	for name, w := range want {
		if got[name] != w {
			t.Errorf("%s = %s, want %s", name, got[name], w)
		}
	}
	var attempts int
	if err := pool.QueryRow(t.Context(), `
		SELECT count(*) FROM task_attempts a JOIN tasks t ON t.id = a.task_id
		WHERE t.run_id = $1 AND t.name = 'bad'`, runID).Scan(&attempts); err != nil {
		t.Fatal(err)
	}
	if attempts != 1 {
		t.Errorf("bad ran %d times, want 1 (permanent errors aren't retried)", attempts)
	}
}
