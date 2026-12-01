package api

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/schedule"
	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/store"
)

// createScheduleRequest is the body of POST /schedules.
type createScheduleRequest struct {
	Name     string          `json:"name"`
	Workflow string          `json:"workflow"`
	Cron     string          `json:"cron"`
	CatchUp  string          `json:"catch_up"` // all (default), latest, skip
	Input    json.RawMessage `json:"input"`
	// Enabled defaults to true; a pointer tells "absent" from false.
	Enabled *bool `json:"enabled"`
}

type scheduleResponse struct {
	ID           uuid.UUID        `json:"id"`
	Name         string           `json:"name"`
	Workflow     string           `json:"workflow"`
	Cron         string           `json:"cron"`
	CatchUp      schedule.CatchUp `json:"catch_up"`
	Input        json.RawMessage  `json:"input,omitempty"`
	Enabled      bool             `json:"enabled"`
	LastFiredFor time.Time        `json:"last_fired_for"`
	NextFireAt   *time.Time       `json:"next_fire_at"`
	CreatedAt    time.Time        `json:"created_at"`
	UpdatedAt    time.Time        `json:"updated_at"`
}

func toScheduleResponse(sc store.Schedule) scheduleResponse {
	return scheduleResponse{
		ID: sc.ID, Name: sc.Name, Workflow: sc.WorkflowName, Cron: sc.Cron, CatchUp: sc.CatchUp,
		Input: sc.Input, Enabled: sc.Enabled, LastFiredFor: sc.LastFiredFor, NextFireAt: sc.NextFireAt,
		CreatedAt: sc.CreatedAt, UpdatedAt: sc.UpdatedAt,
	}
}

func (s *Server) createSchedule(w http.ResponseWriter, r *http.Request) {
	body, ok := readBody(w, r)
	if !ok {
		return
	}
	var req createScheduleRequest
	if err := decodeStrict(body, &req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid_json", err.Error(), nil)
		return
	}
	if string(req.Input) == "null" {
		req.Input = nil
	}

	sc, err := s.store.CreateSchedule(r.Context(), store.CreateScheduleParams{
		Name:         strings.TrimSpace(req.Name),
		WorkflowName: req.Workflow,
		Cron:         strings.TrimSpace(req.Cron),
		CatchUp:      req.CatchUp,
		Input:        req.Input,
		Disabled:     req.Enabled != nil && !*req.Enabled,
	})
	switch {
	case errors.Is(err, store.ErrInvalid):
		writeError(w, http.StatusBadRequest, "invalid_schedule", err.Error(), nil)
	case errors.Is(err, store.ErrNotFound):
		writeError(w, http.StatusBadRequest, "workflow_not_found", fmt.Sprintf("no workflow named %q", req.Workflow), nil)
	case errors.Is(err, store.ErrConflict):
		writeError(w, http.StatusConflict, "schedule_exists", fmt.Sprintf("a schedule named %q already exists", req.Name), nil)
	case err != nil:
		s.internalError(w, r, err)
	default:
		writeJSON(w, http.StatusCreated, toScheduleResponse(sc))
	}
}

func (s *Server) listSchedules(w http.ResponseWriter, r *http.Request) {
	list, err := s.store.ListSchedules(r.Context())
	if err != nil {
		s.internalError(w, r, err)
		return
	}
	// An object, not a bare array, so fields (paging, say) can be added
	// later without breaking clients.
	resp := struct {
		Schedules []scheduleResponse `json:"schedules"`
	}{Schedules: make([]scheduleResponse, len(list))}
	for i, sc := range list {
		resp.Schedules[i] = toScheduleResponse(sc)
	}
	writeJSON(w, http.StatusOK, resp)
}

// setScheduleEnabled serves POST /schedules/{name}/enable and .../disable.
// Both are idempotent: enabling an enabled schedule is a 200 that changes
// nothing.
func (s *Server) setScheduleEnabled(enabled bool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		name := r.PathValue("name")
		sc, err := s.store.SetScheduleEnabled(r.Context(), name, enabled)
		if errors.Is(err, store.ErrNotFound) {
			writeError(w, http.StatusNotFound, "schedule_not_found", fmt.Sprintf("no schedule named %q", name), nil)
			return
		}
		if err != nil {
			s.internalError(w, r, err)
			return
		}
		writeJSON(w, http.StatusOK, toScheduleResponse(sc))
	}
}
