package api

import (
	"context"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/schedule"
	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/store"
)

// The fake's schedule methods mirror the store's validation, using the real
// cron parser.

func (f *fakeStore) CreateSchedule(_ context.Context, p store.CreateScheduleParams) (store.Schedule, error) {
	if f.failAll != nil {
		return store.Schedule{}, f.failAll
	}
	if p.Name == "" {
		return store.Schedule{}, store.ErrInvalid
	}
	if _, err := schedule.Parse(p.Cron); err != nil {
		return store.Schedule{}, store.ErrInvalid
	}
	policy, err := schedule.ParseCatchUp(p.CatchUp)
	if err != nil {
		return store.Schedule{}, store.ErrInvalid
	}
	if _, ok := f.defs[p.WorkflowName]; !ok {
		return store.Schedule{}, store.ErrNotFound
	}
	if f.schedules == nil {
		f.schedules = map[string]store.Schedule{}
	}
	if _, ok := f.schedules[p.Name]; ok {
		return store.Schedule{}, store.ErrConflict
	}
	sc := store.Schedule{ID: uuid.New(), Name: p.Name, WorkflowName: p.WorkflowName, Cron: p.Cron,
		CatchUp: policy, Input: p.Input, Enabled: !p.Disabled, LastFiredFor: time.Now()}
	f.schedules[p.Name] = sc
	return sc, nil
}

func (f *fakeStore) ListSchedules(context.Context) ([]store.Schedule, error) {
	var list []store.Schedule
	for _, sc := range f.schedules {
		list = append(list, sc)
	}
	slices.SortFunc(list, func(a, b store.Schedule) int { return strings.Compare(a.Name, b.Name) })
	return list, nil
}

func (f *fakeStore) SetScheduleEnabled(_ context.Context, name string, enabled bool) (store.Schedule, error) {
	sc, ok := f.schedules[name]
	if !ok {
		return store.Schedule{}, store.ErrNotFound
	}
	sc.Enabled = enabled
	f.schedules[name] = sc
	return sc, nil
}

func TestSchedules(t *testing.T) {
	f := newFake()
	h := newServer(f)
	do(t, h, "POST", "/workflows", validWorkflow)

	rec, body := do(t, h, "POST", "/schedules",
		`{"name":"nightly","workflow":"etl","cron":"0 2 * * *","catch_up":"latest","input":{"x":1}}`)
	if rec.Code != http.StatusCreated || body["name"] != "nightly" || body["catch_up"] != "latest" || body["enabled"] != true {
		t.Fatalf("create = %d %v", rec.Code, body)
	}
	// catch_up defaults to all; enabled:false creates it switched off.
	rec, body = do(t, h, "POST", "/schedules", `{"name":"adhoc","workflow":"etl","cron":"@every 10s","enabled":false}`)
	if rec.Code != http.StatusCreated || body["catch_up"] != "all" || body["enabled"] != false {
		t.Fatalf("create disabled = %d %v", rec.Code, body)
	}

	rec, body = do(t, h, "GET", "/schedules", "")
	list, _ := body["schedules"].([]any)
	if rec.Code != http.StatusOK || len(list) != 2 {
		t.Fatalf("list = %d %v", rec.Code, body)
	}

	rec, body = do(t, h, "POST", "/schedules/adhoc/enable", "")
	if rec.Code != http.StatusOK || body["enabled"] != true {
		t.Errorf("enable = %d %v", rec.Code, body)
	}
	rec, body = do(t, h, "POST", "/schedules/nightly/disable", "")
	if rec.Code != http.StatusOK || body["enabled"] != false {
		t.Errorf("disable = %d %v", rec.Code, body)
	}
}

func TestScheduleErrors(t *testing.T) {
	tests := []struct {
		name, method, path, body string
		status                   int
		code                     string
	}{
		{"bad cron", "POST", "/schedules", `{"name":"s","workflow":"etl","cron":"every tuesday"}`, 400, "invalid_schedule"},
		{"never fires", "POST", "/schedules", `{"name":"s","workflow":"etl","cron":"0 0 30 2 *"}`, 400, "invalid_schedule"},
		{"bad policy", "POST", "/schedules", `{"name":"s","workflow":"etl","cron":"@hourly","catch_up":"some"}`, 400, "invalid_schedule"},
		{"no name", "POST", "/schedules", `{"workflow":"etl","cron":"@hourly"}`, 400, "invalid_schedule"},
		{"unknown workflow", "POST", "/schedules", `{"name":"s","workflow":"nope","cron":"@hourly"}`, 400, "workflow_not_found"},
		{"unknown field", "POST", "/schedules", `{"name":"s","workflow":"etl","cron":"@hourly","tz":"UTC"}`, 400, "invalid_json"},
		{"duplicate", "POST", "/schedules", `{"name":"taken","workflow":"etl","cron":"@hourly"}`, 409, "schedule_exists"},
		{"enable unknown", "POST", "/schedules/nope/enable", "", 404, "schedule_not_found"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := newServer(newFake())
			do(t, h, "POST", "/workflows", validWorkflow)
			do(t, h, "POST", "/schedules", `{"name":"taken","workflow":"etl","cron":"@daily"}`)
			rec, body := do(t, h, tt.method, tt.path, tt.body)
			if rec.Code != tt.status || errCode(body) != tt.code {
				t.Errorf("= %d %v, want %d %s", rec.Code, body, tt.status, tt.code)
			}
		})
	}
}
