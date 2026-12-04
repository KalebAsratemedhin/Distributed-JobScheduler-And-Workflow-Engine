package demo

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/dockerctl"
	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/ledger"
)

type fakeDocker struct {
	mu      sync.Mutex
	actions []string
	logs    map[string][]string
}

func (f *fakeDocker) List(context.Context, string) ([]dockerctl.Container, error) {
	return []dockerctl.Container{
		{ID: "aaaaaaaaaaaa1", Name: "p-worker-1", Service: "worker", State: "running"},
		{ID: "bbbbbbbbbbbb1", Name: "p-scheduler-1", Service: "scheduler", State: "running"},
		{ID: "cccccccccccc1", Name: "p-postgres-1", Service: "postgres", State: "running"},
		{ID: "dddddddddddd1", Name: "p-api-1", Service: "api", State: "running"},
	}, nil
}

func (f *fakeDocker) record(a string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.actions = append(f.actions, a)
	return nil
}
func (f *fakeDocker) Kill(_ context.Context, id string) error  { return f.record("kill " + id) }
func (f *fakeDocker) Start(_ context.Context, id string) error { return f.record("start " + id) }
func (f *fakeDocker) Pause(_ context.Context, id string) error { return f.record("pause " + id) }
func (f *fakeDocker) Unpause(_ context.Context, id string) error {
	return f.record("unpause " + id)
}
func (f *fakeDocker) Stop(_ context.Context, id string, _ time.Duration) error {
	return f.record("stop " + id)
}
func (f *fakeDocker) Logs(_ context.Context, id string, _ time.Time) ([]string, error) {
	return f.logs[id], nil
}

type fakeLedger struct{ run string }

func (f *fakeLedger) Summaries(_ context.Context, run string, _ int) ([]ledger.TaskSummary, error) {
	f.run = run
	return []ledger.TaskSummary{{TaskKey: "r1:unsafe", Account: "acct-2", Rows: 2, Total: 2000, Attempts: []int{1, 2}}}, nil
}

func serve(t *testing.T, h http.Handler, method, path string) (int, map[string]any, []any) {
	t.Helper()
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(method, path, nil))
	var obj map[string]any
	var arr []any
	if err := json.Unmarshal(rec.Body.Bytes(), &obj); err != nil {
		if err := json.Unmarshal(rec.Body.Bytes(), &arr); err != nil {
			t.Fatalf("%s %s: not JSON: %q", method, path, rec.Body.String())
		}
	}
	return rec.Code, obj, arr
}

func newTestServer(d *fakeDocker, l *fakeLedger) http.Handler {
	return New(d, l, Config{Project: "p"}, slog.New(slog.DiscardHandler)).Handler()
}

func TestContainersListsOnlyControllable(t *testing.T) {
	_, _, arr := serve(t, newTestServer(&fakeDocker{}, &fakeLedger{}), "GET", "/demo/containers")
	if len(arr) != 2 {
		t.Fatalf("containers = %v, want worker and scheduler only", arr)
	}
	if id := arr[0].(map[string]any)["id"]; id != "aaaaaaaaaaaa" {
		t.Errorf("id = %v, want the 12-char short ID", id)
	}
}

func TestActions(t *testing.T) {
	d := &fakeDocker{}
	h := newTestServer(d, &fakeLedger{})
	for _, a := range []string{"kill", "pause", "unpause", "start"} {
		if code, body, _ := serve(t, h, "POST", "/demo/containers/p-worker-1/"+a); code != 200 {
			t.Errorf("%s = %d %v", a, code, body)
		}
	}
	if code, _, _ := serve(t, h, "POST", "/demo/containers/p-worker-1/stop"); code != 202 {
		t.Errorf("stop = %d, want 202 (runs in the background)", code)
	}
	// Never the database or the api, never an unknown action.
	if code, _, _ := serve(t, h, "POST", "/demo/containers/p-postgres-1/kill"); code != 404 {
		t.Errorf("kill postgres = %d, want 404", code)
	}
	if code, _, _ := serve(t, h, "POST", "/demo/containers/p-worker-1/rm"); code != 400 {
		t.Errorf("unknown action = %d, want 400", code)
	}
	time.Sleep(50 * time.Millisecond) // let the background stop run
	d.mu.Lock()
	defer d.mu.Unlock()
	if len(d.actions) != 5 || d.actions[0] != "kill aaaaaaaaaaaa1" {
		t.Errorf("actions = %v", d.actions)
	}
}

func TestLogsSearch(t *testing.T) {
	d := &fakeDocker{logs: map[string][]string{
		"aaaaaaaaaaaa1": {
			`{"time":"2026-12-04T10:00:02Z","level":"INFO","msg":"task started","component":"worker","node_id":"w1","task_id":"task-42"}`,
			`{"time":"2026-12-04T10:00:03Z","level":"INFO","msg":"unrelated","component":"worker","node_id":"w1"}`,
		},
		"bbbbbbbbbbbb1": {
			`{"time":"2026-12-04T10:00:01Z","level":"WARN","msg":"reaped task","component":"scheduler","node_id":"s1","task_id":"task-42","epoch":3}`,
		},
		"cccccccccccc1": {`postgres line task-42`}, // postgres: not searched
	}}
	_, body, _ := serve(t, newTestServer(d, &fakeLedger{}), "GET", "/demo/logs?q=task-42")
	lines := body["lines"].([]any)
	if len(lines) != 2 {
		t.Fatalf("lines = %v, want 2", lines)
	}
	first := lines[0].(map[string]any)
	if first["msg"] != "reaped task" || first["container"] != "p-scheduler-1" || first["attrs"].(map[string]any)["epoch"] != 3.0 {
		t.Errorf("first line = %v, want the scheduler's (oldest first)", first)
	}
	if code, _, _ := serve(t, newTestServer(d, &fakeLedger{}), "GET", "/demo/logs?q=ab"); code != 400 {
		t.Errorf("short query = %d, want 400", code)
	}
}

func TestLedger(t *testing.T) {
	l := &fakeLedger{}
	_, _, arr := serve(t, newTestServer(&fakeDocker{}, l), "GET", "/demo/ledger?run=r1")
	if l.run != "r1" || len(arr) != 1 || arr[0].(map[string]any)["task"] != "unsafe" {
		t.Errorf("run=%q ledger = %v", l.run, arr)
	}
}
