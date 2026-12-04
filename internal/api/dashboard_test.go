package api

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/fstest"
	"time"

	"github.com/google/uuid"

	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/observability"
	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/store"
)

// --- fakeStore: dashboard methods ---

func (f *fakeStore) ListRuns(_ context.Context, p store.ListRunsParams) ([]store.RunSummary, *store.RunCursor, error) {
	f.lastList = p
	if f.failAll != nil {
		return nil, nil, f.failAll
	}
	return f.listRuns, f.listNext, nil
}

func (f *fakeStore) GetLeaderLease(_ context.Context, name string) (store.LeaderLease, error) {
	if f.leader == nil {
		return store.LeaderLease{}, store.ErrNotFound
	}
	return *f.leader, nil
}

func (f *fakeStore) ListNodes(context.Context, time.Duration) ([]store.NodeStatus, error) {
	return f.nodes, nil
}

func (f *fakeStore) GetQueueDepth(context.Context) (store.QueueDepth, error) {
	return store.QueueDepth{ByState: map[store.TaskState]int{store.TaskRunnable: 3}, Claimable: 2,
		OldestClaimable: 1500 * time.Millisecond}, nil
}

func (f *fakeStore) RedriveTask(_ context.Context, id uuid.UUID) (store.Redrive, error) {
	if f.redriveErr != nil {
		return store.Redrive{}, f.redriveErr
	}
	return store.Redrive{TaskID: id, RunID: uuid.New(), Name: "a", Unskipped: 2, RunReopened: true}, nil
}

// --- GET /runs ---

func TestListRuns(t *testing.T) {
	f := newFake()
	id := uuid.New()
	created := time.Date(2026, 12, 1, 10, 0, 0, 123456000, time.UTC)
	f.listRuns = []store.RunSummary{{ID: id, WorkflowName: "etl", WorkflowVersion: 2, State: store.RunRunning,
		CreatedAt: created, TaskCounts: map[store.TaskState]int{store.TaskRunning: 1}}}
	f.listNext = &store.RunCursor{CreatedAt: created, ID: id}
	h := newServer(f)

	rec, body := do(t, h, "GET", "/runs?state=failed&limit=10", "")
	if rec.Code != 200 {
		t.Fatalf("= %d %v", rec.Code, body)
	}
	if f.lastList.State != store.RunFailed || f.lastList.Limit != 10 || f.lastList.After != nil {
		t.Errorf("params passed to store = %+v", f.lastList)
	}
	runs := body["runs"].([]any)
	if len(runs) != 1 || runs[0].(map[string]any)["workflow"].(map[string]any)["name"] != "etl" {
		t.Errorf("runs = %v", runs)
	}

	// The cursor round-trips exactly (microseconds included).
	cursor, _ := body["next_cursor"].(string)
	if cursor == "" {
		t.Fatalf("next_cursor missing: %v", body)
	}
	do(t, h, "GET", "/runs?cursor="+cursor, "")
	if a := f.lastList.After; a == nil || !a.CreatedAt.Equal(created) || a.ID != id {
		t.Errorf("decoded cursor = %+v, want %s %s", a, created, id)
	}
}

func TestListRunsLastPageHasNullCursor(t *testing.T) {
	f := newFake()
	_, body := do(t, newServer(f), "GET", "/runs", "")
	if v, ok := body["next_cursor"]; !ok || v != nil {
		t.Errorf("next_cursor = %v (present %v), want null", v, ok)
	}
	if runs, ok := body["runs"].([]any); !ok || len(runs) != 0 {
		t.Errorf("runs = %v, want []", body["runs"])
	}
}

func TestListRunsBadParams(t *testing.T) {
	for _, tt := range []struct{ query, code string }{
		{"state=DONE", "invalid_state"},
		{"limit=0", "invalid_limit"},
		{"limit=abc", "invalid_limit"},
		{"limit=100000", "invalid_limit"},
		{"cursor=!!!", "invalid_cursor"},
		{"cursor=bm90LWEtY3Vyc29y", "invalid_cursor"}, // base64 of "not-a-cursor"
	} {
		rec, body := do(t, newServer(newFake()), "GET", "/runs?"+tt.query, "")
		if rec.Code != 400 || errCode(body) != tt.code {
			t.Errorf("%s: = %d %s, want 400 %s", tt.query, rec.Code, errCode(body), tt.code)
		}
	}
}

// --- GET /cluster ---

func TestCluster(t *testing.T) {
	f := newFake()
	f.leader = &store.LeaderLease{HolderID: "s1", Epoch: 7, Valid: true}
	capacity, inFlight := 4, 2
	f.nodes = []store.NodeStatus{
		{ID: "w1", Kind: store.NodeWorker, Alive: true, Capacity: &capacity, InFlight: &inFlight, RunningTasks: 2},
		{ID: "s1", Kind: store.NodeScheduler, Alive: true},
		{ID: "s2", Kind: store.NodeScheduler, Alive: true},
	}
	rec, body := do(t, newServer(f), "GET", "/cluster", "")
	if rec.Code != 200 {
		t.Fatalf("= %d %v", rec.Code, body)
	}
	if l := body["leader"].(map[string]any); l["holder"] != "s1" || l["epoch"] != 7.0 || l["valid"] != true {
		t.Errorf("leader = %v", l)
	}
	nodes := body["nodes"].([]any)
	leaders := 0
	for _, n := range nodes {
		if n.(map[string]any)["leader"] == true {
			leaders++
			if n.(map[string]any)["id"] != "s1" {
				t.Errorf("wrong node marked leader: %v", n)
			}
		}
	}
	if leaders != 1 {
		t.Errorf("%d nodes marked leader, want 1", leaders)
	}
	q := body["queue"].(map[string]any)
	if q["claimable"] != 2.0 || q["oldest_claimable_seconds"] != 1.5 {
		t.Errorf("queue = %v", q)
	}
}

func TestClusterNoLeaderYet(t *testing.T) {
	rec, body := do(t, newServer(newFake()), "GET", "/cluster", "")
	if rec.Code != 200 || body["leader"] != nil {
		t.Errorf("= %d leader %v, want 200 and null", rec.Code, body["leader"])
	}
}

// --- POST /tasks/{id}/retry ---

func TestRetryTask(t *testing.T) {
	tests := []struct {
		name   string
		id     string
		err    error
		status int
		code   string
	}{
		{"ok", uuid.NewString(), nil, 200, ""},
		{"bad id", "nope", nil, 400, "invalid_id"},
		{"not found", uuid.NewString(), store.ErrNotFound, 404, "task_not_found"},
		{"not failed", uuid.NewString(), store.ErrNotFailed, 409, "task_not_failed"},
		{"db down", uuid.NewString(), errors.New("connection refused"), 500, "internal"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newFake()
			f.redriveErr = tt.err
			rec, body := do(t, newServer(f), "POST", "/tasks/"+tt.id+"/retry", "")
			if rec.Code != tt.status || errCode(body) != tt.code {
				t.Errorf("= %d %s, want %d %s (%v)", rec.Code, errCode(body), tt.status, tt.code, body)
			}
			if tt.status == 200 && (body["state"] != "RUNNABLE" || body["unskipped"] != 2.0 || body["run_reopened"] != true) {
				t.Errorf("body = %v", body)
			}
		})
	}
}

// --- GET /runs/{id}: DAG fields ---

func TestGetRunIncludesEdgesAndAttempts(t *testing.T) {
	f := newFake()
	id := uuid.New()
	worker := "w1"
	f.runs[id] = store.RunDetail{
		Run:  store.Run{ID: id, State: store.RunRunning},
		AsOf: time.Now(),
		Tasks: []store.TaskView{
			{Name: "a", State: store.TaskSucceeded, DependsOn: []string{},
				Attempts: []store.AttemptView{{Number: 1, WorkerID: "w1", State: "SUCCEEDED"}}},
			{Name: "b", State: store.TaskRunning, DependsOn: []string{"a"}, WorkerID: &worker,
				Attempts: []store.AttemptView{{Number: 1, WorkerID: "w1", State: "RUNNING"}}},
		},
	}
	_, body := do(t, newServer(f), "GET", "/runs/"+id.String(), "")
	edges := body["edges"].([]any)
	if len(edges) != 1 || edges[0].(map[string]any)["from"] != "a" || edges[0].(map[string]any)["to"] != "b" {
		t.Errorf("edges = %v", edges)
	}
	b := body["tasks"].([]any)[1].(map[string]any)
	if b["worker_id"] != "w1" || len(b["attempt_history"].([]any)) != 1 {
		t.Errorf("task b = %v", b)
	}
	if body["as_of"] == nil {
		t.Error("as_of missing")
	}
}

// --- /metrics and the UI ---

func TestMetricsEndpointUsesRoutePatterns(t *testing.T) {
	f := newFake()
	reg := observability.NewRegistry()
	h := New(f, slog.New(slog.DiscardHandler), Options{Registry: reg}).Handler()

	do(t, h, "GET", "/runs/"+uuid.NewString(), "") // 404, but routed
	req := httptest.NewRequest("GET", "/metrics", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	out, _ := io.ReadAll(rec.Body)
	text := string(out)
	if rec.Code != 200 {
		t.Fatalf("/metrics = %d", rec.Code)
	}
	if !strings.Contains(text, `http_requests_total{code="404",route="GET /runs/{id}"} 1`) {
		t.Errorf("request not counted under its route pattern:\n%s", grepLines(text, "http_requests_total"))
	}
	if strings.Contains(text, "/runs/"+"0") || strings.Count(text, "route=") == 0 {
		t.Errorf("unexpected route labels:\n%s", grepLines(text, "route="))
	}
	if !strings.Contains(text, "go_goroutines") {
		t.Error("runtime metrics missing")
	}
}

func TestUIServedAndRootRedirects(t *testing.T) {
	ui := fstest.MapFS{"index.html": {Data: []byte("<html>dashboard</html>")}}
	h := New(newFake(), slog.New(slog.DiscardHandler), Options{UI: ui}).Handler()

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("GET", "/ui/", nil))
	if rec.Code != 200 || !strings.Contains(rec.Body.String(), "dashboard") {
		t.Errorf("/ui/ = %d %q", rec.Code, rec.Body.String())
	}
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("GET", "/", nil))
	if rec.Code != http.StatusFound || rec.Header().Get("Location") != "/ui/" {
		t.Errorf("/ = %d Location %q", rec.Code, rec.Header().Get("Location"))
	}
	// Unknown paths still get the JSON 404.
	if rec, body := do(t, h, "GET", "/nope", ""); rec.Code != 404 || errCode(body) != "not_found" {
		t.Errorf("/nope = %d %v", rec.Code, body)
	}
}

func grepLines(text, substr string) string {
	var out []string
	for _, l := range strings.Split(text, "\n") {
		if strings.Contains(l, substr) {
			out = append(out, l)
		}
	}
	return strings.Join(out, "\n")
}

func TestDemoProxy(t *testing.T) {
	// Not configured.
	if rec, body := do(t, newServer(newFake()), "GET", "/demo/status", ""); rec.Code != 404 || errCode(body) != "demo_disabled" {
		t.Errorf("unconfigured = %d %v", rec.Code, body)
	}

	// Configured and running: forwarded with the path intact.
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{"path":"` + r.URL.Path + `"}`))
	}))
	h := New(newFake(), slog.New(slog.DiscardHandler), Options{DemoURL: backend.URL}).Handler()
	if rec, body := do(t, h, "POST", "/demo/containers/w-1/kill", ""); rec.Code != 200 || body["path"] != "/demo/containers/w-1/kill" {
		t.Errorf("proxied = %d %v", rec.Code, body)
	}

	// Configured but not running.
	backend.Close()
	if rec, body := do(t, h, "GET", "/demo/status", ""); rec.Code != 503 || errCode(body) != "demo_unavailable" {
		t.Errorf("down = %d %v", rec.Code, body)
	}
}
