//go:build integration

package store_test

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/google/uuid"

	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/store"
)

func TestLatestDefinition(t *testing.T) {
	_, s, _ := setup(t, diamond("etl"))
	ctx := context.Background()
	v2, err := s.CreateDefinition(ctx, diamond("etl"))
	if err != nil {
		t.Fatal(err)
	}
	got, err := s.LatestDefinition(ctx, "etl")
	if err != nil || got.ID != v2.ID || got.Version != 2 || len(got.Workflow.Tasks) != 4 {
		t.Errorf("LatestDefinition = (%+v, %v), want version 2", got, err)
	}
	if _, err := s.LatestDefinition(ctx, "nope"); !errors.Is(err, store.ErrNotFound) {
		t.Errorf("unknown name: %v, want ErrNotFound", err)
	}
}

func TestGetRun(t *testing.T) {
	_, s, run := startRun(t, diamond("view"))
	ctx := context.Background()

	a := claimNamed(t, s, "A")["A"]
	if _, err := s.Fail(ctx, a.ID, a.AttemptID, "first error", true); err != nil {
		t.Fatal(err)
	}

	d, err := s.GetRun(ctx, run.ID)
	if err != nil {
		t.Fatal(err)
	}
	if d.ID != run.ID || d.State != store.RunFailed || d.WorkflowName != "view" || d.WorkflowVersion != 1 || d.FinishedAt == nil {
		t.Errorf("run = %+v", d.Run)
	}
	names := make([]string, len(d.Tasks))
	for i, tv := range d.Tasks {
		names[i] = tv.Name
	}
	if !slices.Equal(names, []string{"A", "B", "C", "D"}) {
		t.Fatalf("tasks = %v", names)
	}
	A, D := d.Tasks[0], d.Tasks[3]
	if A.State != store.TaskFailed || A.AttemptCount != 1 || A.LastError == nil || *A.LastError != "first error" || len(A.DependsOn) != 0 {
		t.Errorf("A = %+v", A)
	}
	if D.State != store.TaskSkipped || !slices.Equal(D.DependsOn, []string{"B", "C"}) || D.LastError != nil {
		t.Errorf("D = %+v", D)
	}

	if _, err := s.GetRun(ctx, uuid.New()); !errors.Is(err, store.ErrNotFound) {
		t.Errorf("unknown run: %v, want ErrNotFound", err)
	}
}
