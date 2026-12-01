package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"time"

	"github.com/google/uuid"

	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/dag"
	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/store"
)

// Store is the part of *store.Store the API uses. An interface so handlers
// can be tested without a database.
type Store interface {
	CreateDefinition(ctx context.Context, wf *dag.Workflow) (store.Definition, error)
	LatestDefinition(ctx context.Context, name string) (store.Definition, error)
	CreateRun(ctx context.Context, p store.CreateRunParams) (store.Run, bool, error)
	GetRun(ctx context.Context, id uuid.UUID) (store.RunDetail, error)
	CreateSchedule(ctx context.Context, p store.CreateScheduleParams) (store.Schedule, error)
	ListSchedules(ctx context.Context) ([]store.Schedule, error)
	SetScheduleEnabled(ctx context.Context, name string, enabled bool) (store.Schedule, error)
	Ping(ctx context.Context) error
}

var _ Store = (*store.Store)(nil)

// maxBodyBytes caps request bodies. A workflow definition is small; this
// stops a client from making the server buffer arbitrary amounts of data.
const maxBodyBytes = 1 << 20

// Server serves the API.
type Server struct {
	store Store
	log   *slog.Logger
}

// New returns a Server.
func New(s Store, log *slog.Logger) *Server {
	return &Server{store: s, log: log}
}

// Handler returns the API's routes, wrapped in request logging.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /workflows", s.createWorkflow)
	mux.HandleFunc("POST /workflows/{name}/runs", s.createRun)
	mux.HandleFunc("GET /runs/{id}", s.getRun)
	mux.HandleFunc("POST /schedules", s.createSchedule)
	mux.HandleFunc("GET /schedules", s.listSchedules)
	mux.HandleFunc("POST /schedules/{name}/enable", s.setScheduleEnabled(true))
	mux.HandleFunc("POST /schedules/{name}/disable", s.setScheduleEnabled(false))
	mux.HandleFunc("GET /healthz", s.healthz)
	// Anything else: a JSON 404 instead of the mux's plain-text one. "/"
	// matches every method, so a known path with the wrong method also
	// lands here (404, not 405): the price of one error shape everywhere.
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		writeError(w, http.StatusNotFound, "not_found", "no such endpoint", nil)
	})
	return s.logRequests(mux)
}

// --- handlers ---

type definitionResponse struct {
	ID        uuid.UUID `json:"id"`
	Name      string    `json:"name"`
	Version   int       `json:"version"`
	CreatedAt time.Time `json:"created_at"`
}

func (s *Server) createWorkflow(w http.ResponseWriter, r *http.Request) {
	body, ok := readBody(w, r)
	if !ok {
		return
	}
	// Parse decodes strictly (unknown fields rejected) and validates.
	wf, err := dag.Parse(body)
	if err != nil {
		var ve *dag.ValidationError
		if errors.As(err, &ve) {
			writeError(w, http.StatusBadRequest, "invalid_workflow", "the workflow definition is invalid", ve.Problems)
			return
		}
		writeError(w, http.StatusBadRequest, "invalid_json", err.Error(), nil)
		return
	}

	d, err := s.store.CreateDefinition(r.Context(), wf)
	if err != nil {
		s.internalError(w, r, err)
		return
	}
	writeJSON(w, http.StatusCreated, definitionResponse{ID: d.ID, Name: d.Name, Version: d.Version, CreatedAt: d.CreatedAt})
}

// createRunRequest is the body of POST /workflows/{name}/runs. The body is
// optional; an empty body means no input.
type createRunRequest struct {
	Input json.RawMessage `json:"input"`
}

func (s *Server) createRun(w http.ResponseWriter, r *http.Request) {
	body, ok := readBody(w, r)
	if !ok {
		return
	}
	var req createRunRequest
	if len(bytes.TrimSpace(body)) > 0 {
		if err := decodeStrict(body, &req); err != nil {
			writeError(w, http.StatusBadRequest, "invalid_json", err.Error(), nil)
			return
		}
	}
	if string(req.Input) == "null" {
		req.Input = nil
	}

	name := r.PathValue("name")
	def, err := s.store.LatestDefinition(r.Context(), name)
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "workflow_not_found", fmt.Sprintf("no workflow named %q", name), nil)
		return
	}
	if err != nil {
		s.internalError(w, r, err)
		return
	}

	run, created, err := s.store.CreateRun(r.Context(), store.CreateRunParams{
		DefinitionID:   def.ID,
		Input:          req.Input,
		IdempotencyKey: r.Header.Get("Idempotency-Key"),
	})
	switch {
	case errors.Is(err, store.ErrConflict):
		writeError(w, http.StatusConflict, "idempotency_key_reused",
			"this Idempotency-Key was already used for a different request", nil)
		return
	case errors.Is(err, store.ErrInvalid):
		writeError(w, http.StatusBadRequest, "invalid_input", err.Error(), nil)
		return
	case err != nil:
		s.internalError(w, r, err)
		return
	}

	status := http.StatusCreated
	if !created {
		status = http.StatusOK // idempotent replay: the run already existed
	}
	w.Header().Set("Location", "/runs/"+run.ID.String())
	writeJSON(w, status, runResponse{
		ID:             run.ID,
		Workflow:       workflowRef{ID: def.ID, Name: def.Name, Version: def.Version},
		State:          run.State,
		Input:          run.Input,
		IdempotencyKey: run.IdempotencyKey,
		CreatedAt:      run.CreatedAt,
		FinishedAt:     run.FinishedAt,
	})
}

type workflowRef struct {
	ID      uuid.UUID `json:"id"`
	Name    string    `json:"name"`
	Version int       `json:"version"`
}

type runResponse struct {
	ID             uuid.UUID       `json:"id"`
	Workflow       workflowRef     `json:"workflow"`
	State          store.RunState  `json:"state"`
	Input          json.RawMessage `json:"input,omitempty"`
	IdempotencyKey string          `json:"idempotency_key,omitempty"`
	CreatedAt      time.Time       `json:"created_at"`
	FinishedAt     *time.Time      `json:"finished_at"`
	Tasks          []taskResponse  `json:"tasks,omitempty"`
}

type taskResponse struct {
	Name           string          `json:"name"`
	Type           string          `json:"type"`
	State          store.TaskState `json:"state"`
	DependsOn      []string        `json:"depends_on"`
	PendingParents int             `json:"pending_parents"`
	Attempts       int             `json:"attempts"`
	MaxAttempts    int             `json:"max_attempts"`
	Output         json.RawMessage `json:"output,omitempty"`
	LastError      *string         `json:"last_error,omitempty"`
	RunAfter       time.Time       `json:"run_after"`
	StartedAt      *time.Time      `json:"started_at"`
	FinishedAt     *time.Time      `json:"finished_at"`
}

func (s *Server) getRun(w http.ResponseWriter, r *http.Request) {
	id, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_id", "run id must be a UUID", nil)
		return
	}
	d, err := s.store.GetRun(r.Context(), id)
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "run_not_found", "no run with id "+id.String(), nil)
		return
	}
	if err != nil {
		s.internalError(w, r, err)
		return
	}

	resp := runResponse{
		ID:             d.ID,
		Workflow:       workflowRef{ID: d.DefinitionID, Name: d.WorkflowName, Version: d.WorkflowVersion},
		State:          d.State,
		Input:          d.Input,
		IdempotencyKey: d.IdempotencyKey,
		CreatedAt:      d.CreatedAt,
		FinishedAt:     d.FinishedAt,
		Tasks:          make([]taskResponse, len(d.Tasks)),
	}
	for i, t := range d.Tasks {
		resp.Tasks[i] = taskResponse{
			Name: t.Name, Type: t.Type, State: t.State, DependsOn: t.DependsOn,
			PendingParents: t.PendingParents, Attempts: t.AttemptCount, MaxAttempts: t.MaxAttempts,
			Output: t.Output, LastError: t.LastError,
			RunAfter: t.RunAfter, StartedAt: t.StartedAt, FinishedAt: t.FinishedAt,
		}
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) healthz(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	if err := s.store.Ping(ctx); err != nil {
		s.log.Warn("health check failed", "error", err)
		writeError(w, http.StatusServiceUnavailable, "database_unavailable", "the database is not reachable", nil)
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

// --- helpers ---

type errorBody struct {
	Error errorDetail `json:"error"`
}

type errorDetail struct {
	Code    string `json:"code"`
	Message string `json:"message"`
	Details any    `json:"details,omitempty"`
}

func writeError(w http.ResponseWriter, status int, code, msg string, details any) {
	writeJSON(w, status, errorBody{Error: errorDetail{Code: code, Message: msg, Details: details}})
}

// internalError logs the real error and returns a generic 500: internal
// errors can contain SQL and constraint names, which clients shouldn't see.
func (s *Server) internalError(w http.ResponseWriter, r *http.Request, err error) {
	s.log.Error("request failed", "method", r.Method, "path", r.URL.Path, "error", err)
	writeError(w, http.StatusInternalServerError, "internal", "internal server error", nil)
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v) // the status is already sent; nothing useful to do on error
}

// readBody reads the request body up to maxBodyBytes, writing the error
// response itself when it fails.
func readBody(w http.ResponseWriter, r *http.Request) ([]byte, bool) {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBodyBytes))
	if err != nil {
		var tooBig *http.MaxBytesError
		if errors.As(err, &tooBig) {
			writeError(w, http.StatusRequestEntityTooLarge, "body_too_large",
				fmt.Sprintf("request body exceeds %d bytes", maxBodyBytes), nil)
			return nil, false
		}
		writeError(w, http.StatusBadRequest, "invalid_body", "could not read request body", nil)
		return nil, false
	}
	return body, true
}

// decodeStrict decodes exactly one JSON value, rejecting unknown fields.
func decodeStrict(data []byte, v any) error {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		return fmt.Errorf("invalid JSON: %w", err)
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return errors.New("invalid JSON: unexpected data after the object")
	}
	return nil
}

// statusRecorder captures the status code for the request log.
type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (r *statusRecorder) WriteHeader(code int) {
	r.status = code
	r.ResponseWriter.WriteHeader(code)
}

func (s *Server) logRequests(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(rec, r)
		s.log.Info("http request", "method", r.Method, "path", r.URL.Path,
			"status", rec.status, "duration", time.Since(start))
	})
}
