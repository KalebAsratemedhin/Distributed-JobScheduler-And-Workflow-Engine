package api

import (
	"encoding/base64"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/store"
)

// --- GET /runs ---

type runSummaryResponse struct {
	ID             uuid.UUID               `json:"id"`
	Workflow       workflowRef             `json:"workflow"`
	State          store.RunState          `json:"state"`
	IdempotencyKey string                  `json:"idempotency_key,omitempty"`
	CreatedAt      time.Time               `json:"created_at"`
	FinishedAt     *time.Time              `json:"finished_at"`
	TaskCounts     map[store.TaskState]int `json:"task_counts"`
}

type listRunsResponse struct {
	Runs []runSummaryResponse `json:"runs"`
	// NextCursor is passed back as ?cursor= for the next page; null on the
	// last page.
	NextCursor *string `json:"next_cursor"`
}

// listRuns serves GET /runs?state=&limit=&cursor=, newest first.
func (s *Server) listRuns(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	var p store.ListRunsParams

	if st := strings.ToUpper(q.Get("state")); st != "" {
		switch store.RunState(st) {
		case store.RunRunning, store.RunSucceeded, store.RunFailed:
			p.State = store.RunState(st)
		default:
			writeError(w, http.StatusBadRequest, "invalid_state", "state must be one of RUNNING, SUCCEEDED, FAILED", nil)
			return
		}
	}
	if l := q.Get("limit"); l != "" {
		n, err := strconv.Atoi(l)
		if err != nil || n < 1 || n > store.MaxListLimit {
			writeError(w, http.StatusBadRequest, "invalid_limit",
				"limit must be an integer from 1 to "+strconv.Itoa(store.MaxListLimit), nil)
			return
		}
		p.Limit = n
	}
	if c := q.Get("cursor"); c != "" {
		cur, err := decodeCursor(c)
		if err != nil {
			writeError(w, http.StatusBadRequest, "invalid_cursor", "cursor is not one this API returned", nil)
			return
		}
		p.After = &cur
	}

	runs, next, err := s.store.ListRuns(r.Context(), p)
	if err != nil {
		s.internalError(w, r, err)
		return
	}
	resp := listRunsResponse{Runs: make([]runSummaryResponse, len(runs))}
	for i, run := range runs {
		counts := run.TaskCounts
		if counts == nil {
			counts = map[store.TaskState]int{}
		}
		resp.Runs[i] = runSummaryResponse{
			ID:             run.ID,
			Workflow:       workflowRef{ID: run.DefinitionID, Name: run.WorkflowName, Version: run.WorkflowVersion},
			State:          run.State,
			IdempotencyKey: run.IdempotencyKey,
			CreatedAt:      run.CreatedAt,
			FinishedAt:     run.FinishedAt,
			TaskCounts:     counts,
		}
	}
	if next != nil {
		c := encodeCursor(*next)
		resp.NextCursor = &c
	}
	writeJSON(w, http.StatusOK, resp)
}

// The cursor is opaque to clients: base64url of "<created_at>|<id>". It is
// not signed; a forged one only pages from a different place.
func encodeCursor(c store.RunCursor) string {
	raw := c.CreatedAt.UTC().Format(time.RFC3339Nano) + "|" + c.ID.String()
	return base64.RawURLEncoding.EncodeToString([]byte(raw))
}

func decodeCursor(s string) (store.RunCursor, error) {
	raw, err := base64.RawURLEncoding.DecodeString(s)
	if err != nil {
		return store.RunCursor{}, err
	}
	at, id, ok := strings.Cut(string(raw), "|")
	if !ok {
		return store.RunCursor{}, errors.New("malformed cursor")
	}
	t, err := time.Parse(time.RFC3339Nano, at)
	if err != nil {
		return store.RunCursor{}, err
	}
	u, err := uuid.Parse(id)
	if err != nil {
		return store.RunCursor{}, err
	}
	return store.RunCursor{CreatedAt: t, ID: u}, nil
}

// --- GET /cluster ---

type leaderResponse struct {
	Holder     string    `json:"holder"`
	Epoch      int64     `json:"epoch"`
	AcquiredAt time.Time `json:"acquired_at"`
	ExpiresAt  time.Time `json:"expires_at"`
	// Valid: the lease has not expired by the database clock. false means
	// no scheduler leads right now (a failover is in progress).
	Valid bool `json:"valid"`
}

type nodeResponse struct {
	ID           string         `json:"id"`
	Kind         store.NodeKind `json:"kind"`
	Alive        bool           `json:"alive"`
	Leader       bool           `json:"leader"`
	StartedAt    time.Time      `json:"started_at"`
	LastSeenAt   time.Time      `json:"last_seen_at"`
	StoppedAt    *time.Time     `json:"stopped_at"`
	Capacity     *int           `json:"capacity,omitempty"`
	InFlight     *int           `json:"in_flight,omitempty"`
	RunningTasks int            `json:"running_tasks"`
}

type queueResponse struct {
	ByState                map[store.TaskState]int `json:"by_state"`
	Claimable              int                     `json:"claimable"`
	OldestClaimableSeconds float64                 `json:"oldest_claimable_seconds"`
	OutboxPending          int                     `json:"outbox_pending"`
}

type clusterResponse struct {
	// Leader is null if no scheduler has ever been elected.
	Leader *leaderResponse `json:"leader"`
	Nodes  []nodeResponse  `json:"nodes"`
	Queue  queueResponse   `json:"queue"`
}

// cluster serves GET /cluster: who leads, which processes are alive, and
// how deep the queue is. Each part is its own read, so they can be a
// moment apart; this is a status page, not a consistent snapshot.
func (s *Server) cluster(w http.ResponseWriter, r *http.Request) {
	var resp clusterResponse

	l, err := s.store.GetLeaderLease(r.Context(), s.opts.LeaderLease)
	switch {
	case errors.Is(err, store.ErrNotFound):
	case err != nil:
		s.internalError(w, r, err)
		return
	default:
		resp.Leader = &leaderResponse{Holder: l.HolderID, Epoch: l.Epoch, AcquiredAt: l.AcquiredAt,
			ExpiresAt: l.ExpiresAt, Valid: l.Valid}
	}

	nodes, err := s.store.ListNodes(r.Context(), s.opts.NodeStaleAfter)
	if err != nil {
		s.internalError(w, r, err)
		return
	}
	resp.Nodes = make([]nodeResponse, len(nodes))
	for i, n := range nodes {
		resp.Nodes[i] = nodeResponse{
			ID: n.ID, Kind: n.Kind, Alive: n.Alive,
			Leader:    resp.Leader != nil && resp.Leader.Valid && resp.Leader.Holder == n.ID,
			StartedAt: n.StartedAt, LastSeenAt: n.LastSeenAt, StoppedAt: n.StoppedAt,
			Capacity: n.Capacity, InFlight: n.InFlight, RunningTasks: n.RunningTasks,
		}
	}

	q, err := s.store.GetQueueDepth(r.Context())
	if err != nil {
		s.internalError(w, r, err)
		return
	}
	resp.Queue = queueResponse{ByState: q.ByState, Claimable: q.Claimable,
		OldestClaimableSeconds: q.OldestClaimable.Seconds(), OutboxPending: q.OutboxPending}

	writeJSON(w, http.StatusOK, resp)
}

// --- POST /tasks/{id}/retry ---

type retryResponse struct {
	TaskID      uuid.UUID       `json:"task_id"`
	RunID       uuid.UUID       `json:"run_id"`
	Task        string          `json:"task"`
	State       store.TaskState `json:"state"`
	Unskipped   int             `json:"unskipped"`
	RunReopened bool            `json:"run_reopened"`
}

// retryTask serves POST /tasks/{id}/retry: the manual re-drive (T10) of a
// FAILED task. Not idempotent on purpose: a second call finds the task no
// longer FAILED and gets 409, so a double-click can't re-drive twice.
func (s *Server) retryTask(w http.ResponseWriter, r *http.Request) {
	id, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_id", "task id must be a UUID", nil)
		return
	}
	rd, err := s.store.RedriveTask(r.Context(), id)
	switch {
	case errors.Is(err, store.ErrNotFound):
		writeError(w, http.StatusNotFound, "task_not_found", "no task with id "+id.String(), nil)
		return
	case errors.Is(err, store.ErrNotFailed):
		writeError(w, http.StatusConflict, "task_not_failed", "only a FAILED task can be retried", nil)
		return
	case err != nil:
		s.internalError(w, r, err)
		return
	}
	s.log.Info("task re-driven", "run_id", rd.RunID, "task", rd.Name, "task_id", rd.TaskID,
		"unskipped", rd.Unskipped, "run_reopened", rd.RunReopened)
	writeJSON(w, http.StatusOK, retryResponse{TaskID: rd.TaskID, RunID: rd.RunID, Task: rd.Name,
		State: store.TaskRunnable, Unskipped: rd.Unskipped, RunReopened: rd.RunReopened})
}
