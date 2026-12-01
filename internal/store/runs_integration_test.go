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
	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/testdb"
)

// taskRow is what the tests read back, straight from SQL, so the assertions
// don't depend on store code that is itself under test.
type taskRow struct {
	State          string
	PendingParents int
	MaxAttempts    int
	BaseDelay      time.Duration
	MaxDelay       time.Duration
	Timeout        time.Duration
	Input          json.RawMessage
	IdempotencyKey string
}

func readTasks(t *testing.T, pool *pgxpool.Pool, runID uuid.UUID) map[string]taskRow {
	t.Helper()
	rows, err := pool.Query(context.Background(), `
		SELECT name, state, pending_parents, max_attempts, base_delay, max_delay, timeout, input, idempotency_key
		FROM tasks WHERE run_id = $1`, runID)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	out := map[string]taskRow{}
	for rows.Next() {
		var name string
		var r taskRow
		if err := rows.Scan(&name, &r.State, &r.PendingParents, &r.MaxAttempts,
			&r.BaseDelay, &r.MaxDelay, &r.Timeout, &r.Input, &r.IdempotencyKey); err != nil {
			t.Fatal(err)
		}
		out[name] = r
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

// readEdges returns the run's edges as "parent->child" by task name, sorted.
func readEdges(t *testing.T, pool *pgxpool.Pool, runID uuid.UUID) []string {
	t.Helper()
	rows, err := pool.Query(context.Background(), `
		SELECT p.name || '->' || c.name
		FROM task_dependencies d
		JOIN tasks p ON p.id = d.parent_task_id
		JOIN tasks c ON c.id = d.child_task_id
		WHERE d.run_id = $1
		ORDER BY 1`, runID)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var e string
		if err := rows.Scan(&e); err != nil {
			t.Fatal(err)
		}
		out = append(out, e)
	}
	return out
}

func count(t *testing.T, pool *pgxpool.Pool, table string) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(context.Background(), "SELECT count(*) FROM "+table).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func setup(t *testing.T, wf *dag.Workflow) (*pgxpool.Pool, *store.Store, store.Definition) {
	t.Helper()
	pool := testdb.New(t)
	s := store.New(pool)
	d, err := s.CreateDefinition(context.Background(), wf)
	if err != nil {
		t.Fatal(err)
	}
	return pool, s, d
}

// The step's acceptance test: exact states and pending_parents for a diamond.
func TestCreateRunDiamond(t *testing.T) {
	wf := diamond("etl")
	wf.Tasks[3].Retry = &dag.RetryPolicy{MaxAttempts: 5, BaseDelay: dag.Duration(time.Second), MaxDelay: dag.Duration(time.Minute)}
	wf.Tasks[0].Params = json.RawMessage(`{"msg": "hi"}`)
	pool, s, def := setup(t, wf)
	ctx := context.Background()

	run, created, err := s.CreateRun(ctx, store.CreateRunParams{DefinitionID: def.ID})
	if err != nil {
		t.Fatalf("CreateRun: %v", err)
	}
	if !created || run.State != store.RunRunning || run.DefinitionID != def.ID || run.FinishedAt != nil {
		t.Errorf("run = %+v, created = %v", run, created)
	}

	tasks := readTasks(t, pool, run.ID)
	want := map[string]struct {
		state   string
		pending int
	}{
		"A": {"RUNNABLE", 0},
		"B": {"PENDING", 1},
		"C": {"PENDING", 1},
		"D": {"PENDING", 2},
	}
	if len(tasks) != len(want) {
		t.Fatalf("got tasks %v, want %v", slices.Sorted(maps.Keys(tasks)), slices.Sorted(maps.Keys(want)))
	}
	for name, w := range want {
		got := tasks[name]
		if got.State != w.state || got.PendingParents != w.pending {
			t.Errorf("task %s: state=%s pending_parents=%d, want %s/%d", name, got.State, got.PendingParents, w.state, w.pending)
		}
		if key := run.ID.String() + ":" + name; got.IdempotencyKey != key {
			t.Errorf("task %s: idempotency_key = %q, want %q", name, got.IdempotencyKey, key)
		}
	}

	if got, want := readEdges(t, pool, run.ID), []string{"A->B", "A->C", "B->D", "C->D"}; !slices.Equal(got, want) {
		t.Errorf("edges = %v, want %v", got, want)
	}

	// Retry policy and timeout are copied onto the task; no policy means one attempt.
	if d := tasks["D"]; d.MaxAttempts != 5 || d.BaseDelay != time.Second || d.MaxDelay != time.Minute || d.Timeout != 30*time.Second {
		t.Errorf("task D policy = %+v", d)
	}
	if a := tasks["A"]; a.MaxAttempts != 1 || a.BaseDelay != 0 || a.MaxDelay != 0 {
		t.Errorf("task A (no policy) = %+v, want 1 attempt and zero delays", a)
	}
	if a, b := tasks["A"].Input, tasks["B"].Input; string(a) != `{"msg": "hi"}` || b != nil {
		t.Errorf("inputs: A = %s, B = %s; want A's params and B NULL", a, b)
	}
}

func TestCreateRunMultipleRoots(t *testing.T) {
	// Two disconnected components: X -> Y, and Z alone.
	pool, s, def := setup(t, &dag.Workflow{Name: "w", Tasks: []dag.TaskSpec{spec("Y", "X"), spec("X"), spec("Z")}})
	run, _, err := s.CreateRun(context.Background(), store.CreateRunParams{DefinitionID: def.ID})
	if err != nil {
		t.Fatal(err)
	}
	tasks := readTasks(t, pool, run.ID)
	for name, state := range map[string]string{"X": "RUNNABLE", "Z": "RUNNABLE", "Y": "PENDING"} {
		if tasks[name].State != state {
			t.Errorf("task %s = %s, want %s", name, tasks[name].State, state)
		}
	}
	if got := readEdges(t, pool, run.ID); !slices.Equal(got, []string{"X->Y"}) {
		t.Errorf("edges = %v", got)
	}
}

func TestCreateRunInput(t *testing.T) {
	_, s, def := setup(t, diamond("w"))
	ctx := context.Background()

	run, _, err := s.CreateRun(ctx, store.CreateRunParams{DefinitionID: def.ID, Input: json.RawMessage(`{"n": 1}`)})
	if err != nil {
		t.Fatal(err)
	}
	if string(run.Input) != `{"n": 1}` {
		t.Errorf("input = %s", run.Input)
	}
	if _, _, err := s.CreateRun(ctx, store.CreateRunParams{DefinitionID: def.ID, Input: json.RawMessage(`{nope`)}); !errors.Is(err, store.ErrInvalid) {
		t.Errorf("malformed input: got %v, want ErrInvalid", err)
	}
}

func TestCreateRunUnknownDefinition(t *testing.T) {
	pool := testdb.New(t)
	s := store.New(pool)
	_, _, err := s.CreateRun(context.Background(), store.CreateRunParams{DefinitionID: uuid.New()})
	if !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("got %v, want ErrNotFound", err)
	}
	if n := count(t, pool, "workflow_runs"); n != 0 {
		t.Errorf("runs = %d, want 0", n)
	}
}

func TestCreateRunIdempotencyKey(t *testing.T) {
	pool, s, def := setup(t, diamond("w"))
	ctx := context.Background()
	p := store.CreateRunParams{DefinitionID: def.ID, IdempotencyKey: "req-1", Input: json.RawMessage(`{"a":1,"b":2}`)}

	first, created, err := s.CreateRun(ctx, p)
	if err != nil || !created {
		t.Fatalf("first: created=%v err=%v", created, err)
	}

	// Same request again, with the input re-ordered and re-spaced: jsonb
	// equality treats it as the same input.
	p.Input = json.RawMessage(`{ "b": 2, "a": 1 }`)
	second, created, err := s.CreateRun(ctx, p)
	if err != nil {
		t.Fatalf("retry: %v", err)
	}
	if created || second.ID != first.ID || second.IdempotencyKey != "req-1" {
		t.Errorf("retry: created=%v id=%s, want existing run %s", created, second.ID, first.ID)
	}
	if n := count(t, pool, "workflow_runs"); n != 1 {
		t.Errorf("runs = %d, want 1", n)
	}
	if n := count(t, pool, "tasks"); n != 4 {
		t.Errorf("tasks = %d, want 4 (not materialized twice)", n)
	}

	// Same key, different request.
	p.Input = json.RawMessage(`{"a":2}`)
	if _, _, err := s.CreateRun(ctx, p); !errors.Is(err, store.ErrConflict) {
		t.Errorf("same key, different input: got %v, want ErrConflict", err)
	}
	other, err := s.CreateDefinition(ctx, diamond("other"))
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.CreateRun(ctx, store.CreateRunParams{DefinitionID: other.ID, IdempotencyKey: "req-1", Input: json.RawMessage(`{"a":1,"b":2}`)}); !errors.Is(err, store.ErrConflict) {
		t.Errorf("same key, different definition: got %v, want ErrConflict", err)
	}

	// No key: every call is a new run.
	for range 2 {
		if _, created, err := s.CreateRun(ctx, store.CreateRunParams{DefinitionID: def.ID}); err != nil || !created {
			t.Fatalf("no key: created=%v err=%v", created, err)
		}
	}
	if n := count(t, pool, "workflow_runs"); n != 3 {
		t.Errorf("runs = %d, want 3", n)
	}
}

// Many clients retrying the same request at once: exactly one run is created
// and every caller gets it.
func TestCreateRunConcurrentSameKey(t *testing.T) {
	pool, s, def := setup(t, diamond("w"))
	const n = 20

	ids := make([]uuid.UUID, n)
	createdCount := 0
	var mu sync.Mutex
	var wg sync.WaitGroup
	for i := range n {
		wg.Go(func() {
			run, created, err := s.CreateRun(context.Background(), store.CreateRunParams{DefinitionID: def.ID, IdempotencyKey: "same"})
			if err != nil {
				t.Errorf("call %d: %v", i, err)
				return
			}
			mu.Lock()
			defer mu.Unlock()
			ids[i] = run.ID
			if created {
				createdCount++
			}
		})
	}
	wg.Wait()

	if createdCount != 1 {
		t.Errorf("created = %d, want exactly 1", createdCount)
	}
	for i, id := range ids {
		if id != ids[0] {
			t.Errorf("call %d got run %s, want %s", i, id, ids[0])
		}
	}
	if got := count(t, pool, "workflow_runs"); got != 1 {
		t.Errorf("runs = %d, want 1", got)
	}
	if got := count(t, pool, "tasks"); got != 4 {
		t.Errorf("tasks = %d, want 4", got)
	}
}

// The run and its tasks are one transaction: a failure while materializing
// the DAG leaves no run behind. The corrupt definition is inserted with raw
// SQL, bypassing CreateDefinition's validation, so the failure happens after
// the run row has been inserted.
func TestCreateRunIsAtomic(t *testing.T) {
	pool := testdb.New(t)
	s := store.New(pool)
	ctx := context.Background()

	corrupt := `{"name":"c","tasks":[{"name":"A","type":"echo","timeout":"1s"},{"name":"B","type":"echo","timeout":"1s","depends_on":["ghost"]}]}`
	var defID uuid.UUID
	if err := pool.QueryRow(ctx, `INSERT INTO workflow_definitions (name, version, dag) VALUES ('c', 1, $1) RETURNING id`, corrupt).Scan(&defID); err != nil {
		t.Fatal(err)
	}

	if _, _, err := s.CreateRun(ctx, store.CreateRunParams{DefinitionID: defID, IdempotencyKey: "k"}); err == nil {
		t.Fatal("CreateRun of a corrupt definition succeeded")
	}
	for _, table := range []string{"workflow_runs", "tasks", "task_dependencies", "outbox"} {
		if n := count(t, pool, table); n != 0 {
			t.Errorf("%s has %d rows after a failed CreateRun, want 0", table, n)
		}
	}
}
