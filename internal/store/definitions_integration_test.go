//go:build integration

package store_test

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/dag"
	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/store"
	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/testdb"
)

// spec builds a valid task spec.
func spec(name string, deps ...string) dag.TaskSpec {
	return dag.TaskSpec{Name: name, Type: "echo", DependsOn: deps, Timeout: dag.Duration(30 * time.Second)}
}

// diamond is A -> B, A -> C, B -> D, C -> D.
func diamond(name string) *dag.Workflow {
	return &dag.Workflow{Name: name, Tasks: []dag.TaskSpec{
		spec("A"), spec("B", "A"), spec("C", "A"), spec("D", "B", "C"),
	}}
}

func newStore(t *testing.T) (*store.Store, context.Context) {
	t.Helper()
	return store.New(testdb.New(t)), context.Background()
}

func TestCreateDefinitionVersionsPerName(t *testing.T) {
	s, ctx := newStore(t)

	var got []int
	for _, name := range []string{"etl", "etl", "report", "etl"} {
		d, err := s.CreateDefinition(ctx, diamond(name))
		if err != nil {
			t.Fatalf("CreateDefinition(%s): %v", name, err)
		}
		got = append(got, d.Version)
	}
	if want := []int{1, 2, 1, 3}; !slices.Equal(got, want) {
		t.Errorf("versions = %v, want %v (independent per name)", got, want)
	}
}

func TestCreateDefinitionStoresWorkflow(t *testing.T) {
	pool := testdb.New(t)
	s, ctx := store.New(pool), context.Background()

	wf := diamond("etl")
	wf.Tasks[0].Retry = &dag.RetryPolicy{MaxAttempts: 3, BaseDelay: dag.Duration(time.Second), MaxDelay: dag.Duration(time.Minute)}
	wf.Tasks[0].Params = json.RawMessage(`{"msg":"hi"}`)

	d, err := s.CreateDefinition(ctx, wf)
	if err != nil {
		t.Fatal(err)
	}
	if d.Name != "etl" || d.Version != 1 || d.CreatedAt.IsZero() {
		t.Errorf("returned definition = %+v", d)
	}

	var raw []byte
	if err := pool.QueryRow(ctx, `SELECT dag FROM workflow_definitions WHERE id = $1`, d.ID).Scan(&raw); err != nil {
		t.Fatal(err)
	}
	back, err := dag.Parse(raw)
	if err != nil {
		t.Fatalf("stored DAG doesn't parse back: %v\n%s", err, raw)
	}
	// jsonb normalizes whitespace in Params; compare it semantically.
	var gotParams, wantParams any
	_ = json.Unmarshal(back.Tasks[0].Params, &gotParams)
	_ = json.Unmarshal(wf.Tasks[0].Params, &wantParams)
	if !reflect.DeepEqual(gotParams, wantParams) {
		t.Errorf("params = %s, want %s", back.Tasks[0].Params, wf.Tasks[0].Params)
	}
	back.Tasks[0].Params, wf.Tasks[0].Params = nil, nil
	if !reflect.DeepEqual(back, wf) {
		t.Errorf("round trip mismatch:\n got %+v\nwant %+v", back, wf)
	}
}

func TestCreateDefinitionRejectsInvalid(t *testing.T) {
	pool := testdb.New(t)
	s, ctx := store.New(pool), context.Background()

	cyclic := &dag.Workflow{Name: "bad", Tasks: []dag.TaskSpec{spec("A", "B"), spec("B", "A")}}
	_, err := s.CreateDefinition(ctx, cyclic)
	var ve *dag.ValidationError
	if !errors.As(err, &ve) {
		t.Fatalf("got %v, want *dag.ValidationError", err)
	}
	var n int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM workflow_definitions`).Scan(&n); err != nil || n != 0 {
		t.Errorf("definitions = %d (err %v), want 0", n, err)
	}
}

// Without the advisory lock, concurrent creates of the same name read the
// same max(version) and all but one fail on the unique constraint.
func TestCreateDefinitionConcurrentVersions(t *testing.T) {
	s, ctx := newStore(t)
	const n = 20

	versions := make([]int, n)
	errs := make([]error, n)
	var wg sync.WaitGroup
	for i := range n {
		wg.Go(func() {
			d, err := s.CreateDefinition(ctx, diamond("hot"))
			versions[i], errs[i] = d.Version, err
		})
	}
	wg.Wait()

	for i, err := range errs {
		if err != nil {
			t.Fatalf("call %d: %v", i, err)
		}
	}
	slices.Sort(versions)
	for i, v := range versions {
		if v != i+1 {
			t.Fatalf("versions = %v, want 1..%d with no gaps or duplicates", versions, n)
		}
	}
}
