package task_test

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"testing"

	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/task"
)

func noop(context.Context, *task.Task) (json.RawMessage, error) { return nil, nil }

func TestRegistryLookup(t *testing.T) {
	r := task.NewRegistry()
	r.Register("a", noop)

	h, err := r.Lookup("a")
	if err != nil || h == nil {
		t.Fatalf("Lookup(a) = (%v, %v), want a handler", h, err)
	}

	h, err = r.Lookup("missing")
	if !errors.Is(err, task.ErrUnknownType) {
		t.Errorf("Lookup(missing) error = %v, want ErrUnknownType", err)
	}
	if h != nil {
		t.Error("Lookup(missing) returned a non-nil handler")
	}
}

func TestRegistryRegisterPanics(t *testing.T) {
	tests := []struct {
		name     string
		taskType string
		h        task.Handler
	}{
		{"empty type", "", noop},
		{"nil handler", "b", nil},
		{"duplicate", "a", noop},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := task.NewRegistry()
			r.Register("a", noop)
			defer func() {
				if recover() == nil {
					t.Error("Register did not panic")
				}
			}()
			r.Register(tt.taskType, tt.h)
		})
	}
}

func TestRegisterDemo(t *testing.T) {
	r := task.NewRegistry()
	task.RegisterDemo(r)
	want := []string{"always_fail_permanent", "echo", "flaky", "sleep"}
	if got := r.Types(); !slices.Equal(got, want) {
		t.Errorf("Types() = %v, want %v", got, want)
	}
}
