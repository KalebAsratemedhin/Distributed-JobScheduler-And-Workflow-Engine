package dag

import (
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"
)

// task builds a valid TaskSpec with the given dependencies.
func task(name string, deps ...string) TaskSpec {
	return TaskSpec{Name: name, Type: "echo", DependsOn: deps, Timeout: Duration(time.Second)}
}

func wf(tasks ...TaskSpec) *Workflow {
	return &Workflow{Name: "test", Tasks: tasks}
}

// assertTopological checks the defining property of a topological order:
// every task appears exactly once and after all of its dependencies.
func assertTopological(t *testing.T, w *Workflow, order []string) {
	t.Helper()
	if len(order) != len(w.Tasks) {
		t.Fatalf("order has %d tasks, want %d: %v", len(order), len(w.Tasks), order)
	}
	pos := make(map[string]int, len(order))
	for i, name := range order {
		if _, dup := pos[name]; dup {
			t.Fatalf("task %q appears twice in %v", name, order)
		}
		pos[name] = i
	}
	for _, task := range w.Tasks {
		for _, dep := range task.DependsOn {
			if pos[dep] >= pos[task.Name] {
				t.Errorf("%q must come before %q in %v", dep, task.Name, order)
			}
		}
	}
}

func TestTopologicalOrder_Valid(t *testing.T) {
	tests := []struct {
		name string
		wf   *Workflow
		want []string // exact expected order (the algorithm is deterministic)
	}{
		{
			name: "single node",
			wf:   wf(task("a")),
			want: []string{"a"},
		},
		{
			name: "chain",
			wf:   wf(task("a"), task("b", "a"), task("c", "b")),
			want: []string{"a", "b", "c"},
		},
		{
			name: "diamond",
			wf:   wf(task("a"), task("b", "a"), task("c", "a"), task("d", "b", "c")),
			want: []string{"a", "b", "c", "d"},
		},
		{
			name: "disconnected components",
			wf:   wf(task("a"), task("b", "a"), task("x"), task("y", "x")),
			want: []string{"a", "x", "b", "y"},
		},
		{
			name: "dependency declared after dependent",
			wf:   wf(task("child", "parent"), task("parent")),
			want: []string{"parent", "child"},
		},
		{
			name: "fan-out fan-in",
			wf: wf(task("start"),
				task("w1", "start"), task("w2", "start"), task("w3", "start"),
				task("join", "w1", "w2", "w3")),
			want: []string{"start", "w1", "w2", "w3", "join"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := tt.wf.TopologicalOrder()
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			assertTopological(t, tt.wf, got)
			if !slices.Equal(got, tt.want) {
				t.Errorf("order = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestValidate_Invalid(t *testing.T) {
	tests := []struct {
		name string
		wf   *Workflow
		want []Problem // exact problems, in order
	}{
		{
			name: "empty DAG",
			wf:   wf(),
			want: []Problem{{Message: "workflow must have at least one task"}},
		},
		{
			name: "missing workflow name",
			wf:   &Workflow{Name: "  ", Tasks: []TaskSpec{task("a")}},
			want: []Problem{{Message: "workflow name is required"}},
		},
		{
			name: "missing dependency",
			wf:   wf(task("a"), task("b", "nope")),
			want: []Problem{{Task: "b", Message: `depends on unknown task "nope"`}},
		},
		{
			name: "duplicate name",
			wf:   wf(task("a"), task("a")),
			want: []Problem{{Task: "a", Message: "duplicate task name"}},
		},
		{
			name: "duplicate dependency entry",
			wf:   wf(task("a"), task("b", "a", "a")),
			want: []Problem{{Task: "b", Message: `lists dependency "a" more than once`}},
		},
		{
			name: "self loop",
			wf:   wf(task("a", "a")),
			want: []Problem{{Task: "a", Message: "depends on itself"}},
		},
		{
			name: "two node cycle",
			wf:   wf(task("a", "b"), task("b", "a")),
			want: []Problem{{Task: "b", Message: "dependency cycle: b -> a -> b"}},
		},
		{
			name: "longer cycle",
			// a depends on c, b on a, c on b: edges c->a, a->b, b->c.
			wf:   wf(task("a", "c"), task("b", "a"), task("c", "b")),
			want: []Problem{{Task: "b", Message: "dependency cycle: b -> c -> a -> b"}},
		},
		{
			name: "cycle downstream of valid nodes is reported without them",
			// root and tail are fine; x <-> y is the cycle; tail hangs off it.
			wf: wf(task("root"), task("x", "root", "y"), task("y", "x"),
				task("tail", "y")),
			want: []Problem{{Task: "y", Message: "dependency cycle: y -> x -> y"}},
		},
		{
			name: "unnamed task",
			wf:   wf(task("a"), TaskSpec{Type: "echo", Timeout: Duration(time.Second)}),
			want: []Problem{{Message: "task #2 has no name"}},
		},
		{
			name: "missing type and timeout",
			wf:   wf(TaskSpec{Name: "a"}),
			want: []Problem{
				{Task: "a", Message: "type is required"},
				{Task: "a", Message: "timeout must be positive"},
			},
		},
		{
			name: "bad retry policy",
			wf: wf(TaskSpec{Name: "a", Type: "echo", Timeout: Duration(time.Second),
				Retry: &RetryPolicy{MaxAttempts: 0, BaseDelay: Duration(-1), MaxDelay: Duration(-2)}}),
			want: []Problem{
				{Task: "a", Message: "retry.max_attempts must be at least 1"},
				{Task: "a", Message: "retry.base_delay must not be negative"},
				{Task: "a", Message: "retry.max_delay must be >= retry.base_delay"},
			},
		},
		{
			name: "reports all problems at once",
			wf:   wf(task("a", "a"), task("a"), task("b", "ghost")),
			want: []Problem{
				{Task: "a", Message: "duplicate task name"},
				{Task: "a", Message: "depends on itself"},
				{Task: "b", Message: `depends on unknown task "ghost"`},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.wf.Validate()
			var verr *ValidationError
			if !errors.As(err, &verr) {
				t.Fatalf("want *ValidationError, got %v", err)
			}
			if !slices.Equal(verr.Problems, tt.want) {
				t.Errorf("problems =\n  %+v\nwant\n  %+v", verr.Problems, tt.want)
			}

			// TopologicalOrder must refuse invalid graphs too.
			if order, err := tt.wf.TopologicalOrder(); err == nil {
				t.Errorf("TopologicalOrder returned %v, want error", order)
			}
		})
	}
}

func TestValidationError_Error(t *testing.T) {
	err := &ValidationError{Problems: []Problem{
		{Message: "workflow name is required"},
		{Task: "b", Message: `depends on unknown task "x"`},
	}}
	want := `invalid workflow: workflow name is required; task "b": depends on unknown task "x"`
	if got := err.Error(); got != want {
		t.Errorf("Error() = %q, want %q", got, want)
	}
}

func TestParse(t *testing.T) {
	const valid = `{
		"name": "etl",
		"tasks": [
			{"name": "extract", "type": "echo", "timeout": "30s",
			 "params": {"msg": "hi"}},
			{"name": "load", "type": "sleep", "depends_on": ["extract"], "timeout": "1m",
			 "retry": {"max_attempts": 3, "base_delay": "500ms", "max_delay": "10s"}}
		]
	}`

	t.Run("valid", func(t *testing.T) {
		w, err := Parse([]byte(valid))
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		load := w.Tasks[1]
		if load.Timeout != Duration(time.Minute) {
			t.Errorf("timeout = %v, want 1m", time.Duration(load.Timeout))
		}
		want := RetryPolicy{MaxAttempts: 3, BaseDelay: Duration(500 * time.Millisecond), MaxDelay: Duration(10 * time.Second)}
		if load.Retry == nil || *load.Retry != want {
			t.Errorf("retry = %+v, want %+v", load.Retry, want)
		}
		if string(w.Tasks[0].Params) != `{"msg": "hi"}` {
			t.Errorf("params = %s", w.Tasks[0].Params)
		}
	})

	errorCases := []struct {
		name    string
		input   string
		wantErr string
	}{
		{"malformed JSON", `{"name": `, "invalid workflow JSON"},
		{"unknown field (typo)", `{"name":"x","tasks":[{"name":"a","type":"echo","timeout":"1s","depends-on":["b"]}]}`, `unknown field "depends-on"`},
		{"numeric duration", `{"name":"x","tasks":[{"name":"a","type":"echo","timeout":1000}]}`, "duration must be a string"},
		{"bad duration string", `{"name":"x","tasks":[{"name":"a","type":"echo","timeout":"soon"}]}`, `invalid duration "soon"`},
		{"trailing data", `{"name":"x","tasks":[{"name":"a","type":"echo","timeout":"1s"}]} {}`, "unexpected data after"},
		{"fails validation", `{"name":"x","tasks":[]}`, "at least one task"},
	}
	for _, tt := range errorCases {
		t.Run(tt.name, func(t *testing.T) {
			_, err := Parse([]byte(tt.input))
			if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
				t.Errorf("err = %v, want it to contain %q", err, tt.wantErr)
			}
		})
	}
}

func TestDuration_JSONRoundTrip(t *testing.T) {
	in := Duration(90 * time.Second)
	b, err := json.Marshal(in)
	if err != nil {
		t.Fatal(err)
	}
	if string(b) != `"1m30s"` {
		t.Errorf("marshal = %s, want \"1m30s\"", b)
	}
	var out Duration
	if err := json.Unmarshal(b, &out); err != nil {
		t.Fatal(err)
	}
	if out != in {
		t.Errorf("round trip = %v, want %v", out, in)
	}
}
