// Package demo is the HTTP server of the demo control service (cmd/demo):
// the fault-injection buttons of the dashboard's demo mode.
//
//	GET  /demo/status                        timings and links, to check the setup
//	GET  /demo/containers                    worker and scheduler containers
//	POST /demo/containers/{name}/{action}    kill, stop, start, pause, unpause
//	GET  /demo/logs?q=<text>&minutes=30      engine log lines containing text
//	GET  /demo/ledger?run=<run id>           ledger writes per task
//
// It runs as its own container, only with `make demo`, because it needs the
// Docker socket, which is root on the host. The API proxies /demo/ to it so
// the dashboard stays same-origin; the engine itself never talks to Docker.
//
// Only containers of the configured compose project, and only of the
// worker and scheduler services, can be acted on.
package demo

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/dockerctl"
	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/ledger"
)

// Docker is the part of *dockerctl.Client the server uses.
type Docker interface {
	List(ctx context.Context, project string) ([]dockerctl.Container, error)
	Kill(ctx context.Context, id string) error
	Stop(ctx context.Context, id string, grace time.Duration) error
	Start(ctx context.Context, id string) error
	Pause(ctx context.Context, id string) error
	Unpause(ctx context.Context, id string) error
	Logs(ctx context.Context, id string, since time.Time) ([]string, error)
}

// Ledger is the part of *ledger.Ledger the server uses.
type Ledger interface {
	Summaries(ctx context.Context, runID string, limit int) ([]ledger.TaskSummary, error)
}

var (
	_ Docker = (*dockerctl.Client)(nil)
	_ Ledger = (*ledger.Ledger)(nil)
)

// Config configures the server.
type Config struct {
	// Project is the compose project whose containers may be controlled.
	Project string
	// StopGrace is passed to docker stop: SIGTERM, then SIGKILL after it.
	// Match the compose stop_grace_period (40s for workers).
	StopGrace time.Duration
	// The cluster's timings, shown on the demo page so a presenter can see
	// whether the short demo timings are in effect.
	Lease, Heartbeat, Reaper time.Duration
	// Host ports of Grafana and Prometheus, for links.
	GrafanaPort, PrometheusPort string
}

// controllable are the services whose containers the demo may act on.
// Never postgres or the api: breaking those ends the demo.
var controllable = map[string]bool{"worker": true, "scheduler": true}

// logServices are the services whose logs /demo/logs searches.
var logServices = map[string]bool{"worker": true, "scheduler": true, "api": true}

// Server serves the demo API.
type Server struct {
	docker Docker
	ledger Ledger
	cfg    Config
	log    *slog.Logger
}

// New returns a Server.
func New(d Docker, l Ledger, cfg Config, log *slog.Logger) *Server {
	if cfg.StopGrace <= 0 {
		cfg.StopGrace = 45 * time.Second
	}
	return &Server{docker: d, ledger: l, cfg: cfg, log: log}
}

// Handler returns the routes.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /demo/status", s.status)
	mux.HandleFunc("GET /demo/containers", s.containers)
	mux.HandleFunc("POST /demo/containers/{name}/{action}", s.act)
	mux.HandleFunc("GET /demo/logs", s.logs)
	mux.HandleFunc("GET /demo/ledger", s.ledgerSummary)
	mux.HandleFunc("/", func(w http.ResponseWriter, _ *http.Request) {
		writeError(w, http.StatusNotFound, "not_found", "no such demo endpoint")
	})
	return mux
}

func (s *Server) status(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{
		"project":            s.cfg.Project,
		"lease_seconds":      s.cfg.Lease.Seconds(),
		"heartbeat_seconds":  s.cfg.Heartbeat.Seconds(),
		"reaper_seconds":     s.cfg.Reaper.Seconds(),
		"grafana_port":       s.cfg.GrafanaPort,
		"prometheus_port":    s.cfg.PrometheusPort,
		"stop_grace_seconds": s.cfg.StopGrace.Seconds(),
	})
}

type containerResponse struct {
	ID      string `json:"id"` // short ID = hostname = node_id prefix
	Name    string `json:"name"`
	Service string `json:"service"`
	Number  int    `json:"number"`
	State   string `json:"state"`
	Status  string `json:"status"`
}

func (s *Server) containers(w http.ResponseWriter, r *http.Request) {
	cs, err := s.docker.List(r.Context(), s.cfg.Project)
	if err != nil {
		s.internalError(w, err)
		return
	}
	out := []containerResponse{}
	for _, c := range cs {
		if controllable[c.Service] {
			out = append(out, containerResponse{ID: c.ShortID(), Name: c.Name, Service: c.Service,
				Number: c.Number, State: c.State, Status: c.Status})
		}
	}
	writeJSON(w, http.StatusOK, out)
}

// find returns the project's controllable container with this name.
func (s *Server) find(ctx context.Context, name string) (dockerctl.Container, error) {
	cs, err := s.docker.List(ctx, s.cfg.Project)
	if err != nil {
		return dockerctl.Container{}, err
	}
	for _, c := range cs {
		if c.Name == name && controllable[c.Service] {
			return c, nil
		}
	}
	return dockerctl.Container{}, dockerctl.ErrNotFound
}

func (s *Server) act(w http.ResponseWriter, r *http.Request) {
	name, action := r.PathValue("name"), r.PathValue("action")
	c, err := s.find(r.Context(), name)
	if errors.Is(err, dockerctl.ErrNotFound) {
		writeError(w, http.StatusNotFound, "container_not_found",
			"no worker or scheduler container named "+name+" in project "+s.cfg.Project)
		return
	}
	if err != nil {
		s.internalError(w, err)
		return
	}

	var do func(context.Context) error
	switch action {
	case "kill":
		do = func(ctx context.Context) error { return s.docker.Kill(ctx, c.ID) }
	case "start":
		do = func(ctx context.Context) error { return s.docker.Start(ctx, c.ID) }
	case "pause":
		do = func(ctx context.Context) error { return s.docker.Pause(ctx, c.ID) }
	case "unpause":
		do = func(ctx context.Context) error { return s.docker.Unpause(ctx, c.ID) }
	case "stop":
		// A graceful stop takes up to StopGrace (a worker drains its
		// tasks), longer than anyone should wait on a button. Run it in
		// the background; the containers list shows when it is done.
		s.log.Info("demo action", "action", action, "container", c.Name)
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), s.cfg.StopGrace+15*time.Second)
			defer cancel()
			if err := s.docker.Stop(ctx, c.ID, s.cfg.StopGrace); err != nil {
				s.log.Error("demo stop failed", "container", c.Name, "error", err)
			}
		}()
		writeJSON(w, http.StatusAccepted, map[string]string{"container": c.Name, "action": action, "result": "stopping"})
		return
	default:
		writeError(w, http.StatusBadRequest, "invalid_action", "action must be one of kill, stop, start, pause, unpause")
		return
	}

	s.log.Info("demo action", "action", action, "container", c.Name)
	if err := do(r.Context()); err != nil {
		writeError(w, http.StatusConflict, "docker_error", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"container": c.Name, "action": action, "result": "done"})
}

// LogLine is one engine log line that matched a search.
type LogLine struct {
	Time      string         `json:"time"`
	Container string         `json:"container"`
	Component string         `json:"component"`
	NodeID    string         `json:"node_id"`
	Level     string         `json:"level"`
	Msg       string         `json:"msg"`
	Attrs     map[string]any `json:"attrs"`
}

const maxLogLines = 300

// logs searches the logs of every worker, scheduler and api container for
// lines containing q: the dashboard's version of
// `docker compose logs worker scheduler | grep <task_id>`.
func (s *Server) logs(w http.ResponseWriter, r *http.Request) {
	q := strings.TrimSpace(r.URL.Query().Get("q"))
	if len(q) < 4 {
		writeError(w, http.StatusBadRequest, "invalid_query", "q must be at least 4 characters (a task, run or attempt ID)")
		return
	}
	minutes := 30
	if m := r.URL.Query().Get("minutes"); m != "" {
		n, err := strconv.Atoi(m)
		if err != nil || n < 1 || n > 240 {
			writeError(w, http.StatusBadRequest, "invalid_minutes", "minutes must be 1..240")
			return
		}
		minutes = n
	}
	since := time.Now().Add(-time.Duration(minutes) * time.Minute)

	cs, err := s.docker.List(r.Context(), s.cfg.Project)
	if err != nil {
		s.internalError(w, err)
		return
	}
	var (
		mu    sync.Mutex
		lines []LogLine
		wg    sync.WaitGroup
	)
	for _, c := range cs {
		if !logServices[c.Service] {
			continue
		}
		wg.Go(func() {
			raw, err := s.docker.Logs(r.Context(), c.ID, since)
			if err != nil {
				s.log.Warn("demo logs failed", "container", c.Name, "error", err)
				return
			}
			var found []LogLine
			for _, l := range raw {
				if strings.Contains(l, q) {
					found = append(found, parseLine(c.Name, l))
				}
			}
			mu.Lock()
			lines = append(lines, found...)
			mu.Unlock()
		})
	}
	wg.Wait()

	// slog's JSON time is RFC 3339 with the same zone in every container,
	// so it sorts as a string.
	sort.SliceStable(lines, func(i, j int) bool { return lines[i].Time < lines[j].Time })
	truncated := false
	if len(lines) > maxLogLines {
		lines, truncated = lines[len(lines)-maxLogLines:], true
	}
	if lines == nil {
		lines = []LogLine{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"lines": lines, "truncated": truncated})
}

// parseLine splits a slog JSON line into the fields the UI shows in columns
// and the rest. A line that isn't JSON (a panic trace) is kept as msg.
func parseLine(container, raw string) LogLine {
	var m map[string]any
	if err := json.Unmarshal([]byte(raw), &m); err != nil {
		return LogLine{Container: container, Msg: raw, Attrs: map[string]any{}}
	}
	str := func(k string) string {
		v, _ := m[k].(string)
		delete(m, k)
		return v
	}
	return LogLine{
		Time: str("time"), Component: str("component"), NodeID: str("node_id"),
		Level: str("level"), Msg: str("msg"), Container: container, Attrs: m,
	}
}

type ledgerResponse struct {
	TaskKey   string    `json:"task_key"`
	Task      string    `json:"task"`
	Account   string    `json:"account"`
	Rows      int       `json:"rows"`
	Total     int64     `json:"total"`
	Attempts  []int     `json:"attempts"`
	LastWrite time.Time `json:"last_write"`
}

func (s *Server) ledgerSummary(w http.ResponseWriter, r *http.Request) {
	sums, err := s.ledger.Summaries(r.Context(), r.URL.Query().Get("run"), 20)
	if err != nil {
		s.internalError(w, err)
		return
	}
	out := make([]ledgerResponse, len(sums))
	for i, t := range sums {
		_, task, _ := strings.Cut(t.TaskKey, ":")
		out[i] = ledgerResponse{TaskKey: t.TaskKey, Task: task, Account: t.Account, Rows: t.Rows,
			Total: t.Total, Attempts: t.Attempts, LastWrite: t.LastWrite}
	}
	writeJSON(w, http.StatusOK, out)
}

// --- helpers (same error shape as the API) ---

func (s *Server) internalError(w http.ResponseWriter, err error) {
	s.log.Error("demo request failed", "error", err)
	writeError(w, http.StatusInternalServerError, "internal", err.Error())
}

func writeError(w http.ResponseWriter, status int, code, msg string) {
	writeJSON(w, status, map[string]any{"error": map[string]string{"code": code, "message": msg}})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
