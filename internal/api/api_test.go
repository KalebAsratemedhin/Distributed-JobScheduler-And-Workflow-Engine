package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/dag"
	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/store"
)

// fakeStore keeps definitions and runs in memory.
type fakeStore struct {
	defs      map[string]store.Definition
	runs      map[uuid.UUID]store.RunDetail
	byKey     map[string]uuid.UUID
	lastRun   store.CreateRunParams
	schedules map[string]store.Schedule
	pingErr   error
	failAll   error // returned by every write, to test 500s

	// dashboard (dashboard_test.go)
	listRuns   []store.RunSummary
	listNext   *store.RunCursor
	lastList   store.ListRunsParams
	leader     *store.LeaderLease
	nodes      []store.NodeStatus
	redriveErr error
}

func newFake() *fakeStore {
	return &fakeStore{defs: map[string]store.Definition{}, runs: map[uuid.UUID]store.RunDetail{}, byKey: map[string]uuid.UUID{}}
}

func (f *fakeStore) CreateDefinition(_ context.Context, wf *dag.Workflow) (store.Definition, error) {
	if f.failAll != nil {
		return store.Definition{}, f.failAll
	}
	d := store.Definition{ID: uuid.New(), Name: wf.Name, Version: f.defs[wf.Name].Version + 1, Workflow: *wf, CreatedAt: time.Now()}
	f.defs[wf.Name] = d
	return d, nil
}

func (f *fakeStore) LatestDefinition(_ context.Context, name string) (store.Definition, error) {
	d, ok := f.defs[name]
	if !ok {
		return store.Definition{}, store.ErrNotFound
	}
	return d, nil
}

func (f *fakeStore) CreateRun(_ context.Context, p store.CreateRunParams) (store.Run, bool, error) {
	f.lastRun = p
	if len(p.Input) > 0 && !json.Valid(p.Input) {
		return store.Run{}, false, store.ErrInvalid
	}
	if id, ok := f.byKey[p.IdempotencyKey]; ok && p.IdempotencyKey != "" {
		existing := f.runs[id]
		if string(existing.Input) != string(p.Input) {
			return store.Run{}, false, store.ErrConflict
		}
		return existing.Run, false, nil
	}
	r := store.Run{ID: uuid.New(), DefinitionID: p.DefinitionID, State: store.RunRunning, Input: p.Input,
		IdempotencyKey: p.IdempotencyKey, CreatedAt: time.Now()}
	f.runs[r.ID] = store.RunDetail{Run: r}
	if p.IdempotencyKey != "" {
		f.byKey[p.IdempotencyKey] = r.ID
	}
	return r, true, nil
}

func (f *fakeStore) GetRun(_ context.Context, id uuid.UUID) (store.RunDetail, error) {
	d, ok := f.runs[id]
	if !ok {
		return store.RunDetail{}, store.ErrNotFound
	}
	return d, nil
}

func (f *fakeStore) Ping(context.Context) error { return f.pingErr }

func do(t *testing.T, h http.Handler, method, path, body string, headers ...string) (*httptest.ResponseRecorder, map[string]any) {
	t.Helper()
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	for i := 0; i+1 < len(headers); i += 2 {
		req.Header.Set(headers[i], headers[i+1])
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	var out map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatalf("%s %s: response is not JSON: %q", method, path, rec.Body.String())
	}
	if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
		t.Errorf("%s %s: Content-Type = %q", method, path, ct)
	}
	return rec, out
}

func errCode(body map[string]any) string {
	e, _ := body["error"].(map[string]any)
	code, _ := e["code"].(string)
	return code
}

func newServer(f *fakeStore) http.Handler {
	return New(f, slog.New(slog.DiscardHandler), Options{}).Handler()
}

const validWorkflow = `{"name":"etl","tasks":[{"name":"a","type":"echo","timeout":"5s"},{"name":"b","type":"echo","timeout":"5s","depends_on":["a"]}]}`

func TestCreateWorkflow(t *testing.T) {
	h := newServer(newFake())

	rec, body := do(t, h, "POST", "/workflows", validWorkflow)
	if rec.Code != http.StatusCreated || body["name"] != "etl" || body["version"] != 1.0 {
		t.Errorf("first create = %d %v", rec.Code, body)
	}
	_, body = do(t, h, "POST", "/workflows", validWorkflow)
	if body["version"] != 2.0 {
		t.Errorf("second create version = %v, want 2", body["version"])
	}
}

func TestCreateWorkflowErrors(t *testing.T) {
	tests := []struct {
		name, body string
		status     int
		code       string
	}{
		{"malformed", `{"name":`, 400, "invalid_json"},
		{"unknown field", `{"name":"x","tasks":[],"extra":1}`, 400, "invalid_json"},
		{"cycle", `{"name":"x","tasks":[{"name":"a","type":"echo","timeout":"1s","depends_on":["b"]},{"name":"b","type":"echo","timeout":"1s","depends_on":["a"]}]}`, 400, "invalid_workflow"},
		{"too big", `{"name":"` + strings.Repeat("x", maxBodyBytes) + `"}`, 413, "body_too_large"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rec, body := do(t, newServer(newFake()), "POST", "/workflows", tt.body)
			if rec.Code != tt.status || errCode(body) != tt.code {
				t.Errorf("= %d %s, want %d %s (%v)", rec.Code, errCode(body), tt.status, tt.code, body)
			}
		})
	}
}

// Validation problems are returned as structured details, one per problem.
func TestCreateWorkflowValidationDetails(t *testing.T) {
	_, body := do(t, newServer(newFake()), "POST", "/workflows",
		`{"name":"x","tasks":[{"name":"a","type":"echo","timeout":"1s","depends_on":["ghost"]}]}`)
	details, _ := body["error"].(map[string]any)["details"].([]any)
	if len(details) == 0 {
		t.Fatalf("no details: %v", body)
	}
	first := details[0].(map[string]any)
	if first["task"] != "a" || !strings.Contains(first["message"].(string), "ghost") {
		t.Errorf("detail = %v", first)
	}
}

func TestCreateRun(t *testing.T) {
	f := newFake()
	h := newServer(f)
	do(t, h, "POST", "/workflows", validWorkflow)

	rec, body := do(t, h, "POST", "/workflows/etl/runs", `{"input":{"date":"2026-11-28"}}`)
	if rec.Code != http.StatusCreated || body["state"] != "RUNNING" {
		t.Fatalf("create run = %d %v", rec.Code, body)
	}
	if loc := rec.Header().Get("Location"); loc != "/runs/"+body["id"].(string) {
		t.Errorf("Location = %q", loc)
	}
	if string(f.lastRun.Input) != `{"date":"2026-11-28"}` {
		t.Errorf("input passed to store = %s", f.lastRun.Input)
	}

	// No body at all is fine: no input.
	if rec, _ := do(t, h, "POST", "/workflows/etl/runs", ""); rec.Code != http.StatusCreated || f.lastRun.Input != nil {
		t.Errorf("empty body = %d, input %s", rec.Code, f.lastRun.Input)
	}
}

func TestCreateRunIdempotencyKey(t *testing.T) {
	h := newServer(newFake())
	do(t, h, "POST", "/workflows", validWorkflow)

	rec1, b1 := do(t, h, "POST", "/workflows/etl/runs", `{"input":1}`, "Idempotency-Key", "k1")
	rec2, b2 := do(t, h, "POST", "/workflows/etl/runs", `{"input":1}`, "Idempotency-Key", "k1")
	if rec1.Code != 201 || rec2.Code != 200 || b1["id"] != b2["id"] {
		t.Errorf("replay: %d %v then %d %v, want 201 then 200 with the same id", rec1.Code, b1["id"], rec2.Code, b2["id"])
	}
	rec3, b3 := do(t, h, "POST", "/workflows/etl/runs", `{"input":2}`, "Idempotency-Key", "k1")
	if rec3.Code != http.StatusConflict || errCode(b3) != "idempotency_key_reused" {
		t.Errorf("reuse = %d %v, want 409", rec3.Code, b3)
	}
}

func TestCreateRunErrors(t *testing.T) {
	f := newFake()
	h := newServer(f)
	do(t, h, "POST", "/workflows", validWorkflow)

	tests := []struct {
		name, path, body string
		status           int
		code             string
	}{
		{"unknown workflow", "/workflows/nope/runs", "", 404, "workflow_not_found"},
		{"unknown field", "/workflows/etl/runs", `{"inptu":1}`, 400, "invalid_json"},
		{"trailing data", "/workflows/etl/runs", `{} {}`, 400, "invalid_json"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rec, body := do(t, h, "POST", tt.path, tt.body)
			if rec.Code != tt.status || errCode(body) != tt.code {
				t.Errorf("= %d %s, want %d %s", rec.Code, errCode(body), tt.status, tt.code)
			}
		})
	}
}

func TestGetRun(t *testing.T) {
	f := newFake()
	h := newServer(f)
	id := uuid.New()
	errText := "boom"
	f.runs[id] = store.RunDetail{
		Run:          store.Run{ID: id, State: store.RunFailed, CreatedAt: time.Now()},
		WorkflowName: "etl", WorkflowVersion: 3,
		Tasks: []store.TaskView{
			{Name: "a", Type: "echo", State: store.TaskFailed, DependsOn: []string{}, AttemptCount: 2, MaxAttempts: 2, LastError: &errText},
			{Name: "b", Type: "echo", State: store.TaskSkipped, DependsOn: []string{"a"}, PendingParents: 1},
		},
	}

	rec, body := do(t, h, "GET", "/runs/"+id.String(), "")
	if rec.Code != 200 || body["state"] != "FAILED" {
		t.Fatalf("= %d %v", rec.Code, body)
	}
	wf := body["workflow"].(map[string]any)
	tasks := body["tasks"].([]any)
	a, b := tasks[0].(map[string]any), tasks[1].(map[string]any)
	if wf["name"] != "etl" || wf["version"] != 3.0 || len(tasks) != 2 {
		t.Errorf("body = %v", body)
	}
	if a["last_error"] != "boom" || a["attempts"] != 2.0 || b["state"] != "SKIPPED" || b["depends_on"].([]any)[0] != "a" {
		t.Errorf("tasks = %v", tasks)
	}

	if rec, body := do(t, h, "GET", "/runs/not-a-uuid", ""); rec.Code != 400 || errCode(body) != "invalid_id" {
		t.Errorf("bad id = %d %v", rec.Code, body)
	}
	if rec, body := do(t, h, "GET", "/runs/"+uuid.NewString(), ""); rec.Code != 404 || errCode(body) != "run_not_found" {
		t.Errorf("unknown id = %d %v", rec.Code, body)
	}
}

func TestHealthz(t *testing.T) {
	f := newFake()
	h := newServer(f)
	if rec, body := do(t, h, "GET", "/healthz", ""); rec.Code != 200 || body["status"] != "ok" {
		t.Errorf("healthy = %d %v", rec.Code, body)
	}
	f.pingErr = errors.New("connection refused")
	if rec, body := do(t, h, "GET", "/healthz", ""); rec.Code != 503 || errCode(body) != "database_unavailable" {
		t.Errorf("unhealthy = %d %v", rec.Code, body)
	}
}

// Internal errors are logged, never shown: the client gets a generic 500.
func TestInternalErrorsAreHidden(t *testing.T) {
	f := newFake()
	f.failAll = fmt.Errorf("insert: ERROR: duplicate key violates constraint \"secret_internal_name\"")
	rec, body := do(t, newServer(f), "POST", "/workflows", validWorkflow)
	if rec.Code != 500 || errCode(body) != "internal" || strings.Contains(rec.Body.String(), "secret_internal_name") {
		t.Errorf("= %d %s", rec.Code, rec.Body.String())
	}
}

func TestUnknownRouteIsJSON404(t *testing.T) {
	if rec, body := do(t, newServer(newFake()), "GET", "/nope", ""); rec.Code != 404 || errCode(body) != "not_found" {
		t.Errorf("= %d %v", rec.Code, body)
	}
}
