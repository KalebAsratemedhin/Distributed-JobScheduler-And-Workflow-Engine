package task_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/retry"
	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/task"
)

// newTask builds the Task a worker would pass, with the given params.
func newTask(input string) *task.Task {
	t := &task.Task{RunID: "run-1", Name: "t", Attempt: 1, IdempotencyKey: "run-1:t"}
	if input != "" {
		t.Input = json.RawMessage(input)
	}
	return t
}

func TestEcho(t *testing.T) {
	tests := []struct{ input, want string }{
		{`{"msg":"hi"}`, `{"msg":"hi"}`},
		{``, ``},
	}
	for _, tt := range tests {
		out, err := task.Echo(t.Context(), newTask(tt.input))
		if err != nil || string(out) != tt.want {
			t.Errorf("Echo(%q) = (%s, %v), want (%s, nil)", tt.input, out, err, tt.want)
		}
	}
}

func TestSleepCompletes(t *testing.T) {
	out, err := task.Sleep(t.Context(), newTask(`{"duration":"10ms"}`))
	if err != nil {
		t.Fatalf("Sleep: %v", err)
	}
	if string(out) != `{"slept":"10ms"}` {
		t.Errorf("output = %s", out)
	}
}

// The attempt timeout arrives as ctx cancellation; Sleep must stop promptly
// and report a retryable error.
func TestSleepHonorsContext(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()

	start := time.Now()
	_, err := task.Sleep(ctx, newTask(`{"duration":"1h"}`))
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("Sleep took %s after its context ended", elapsed)
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("error = %v, want DeadlineExceeded", err)
	}
	if retry.IsPermanent(err) {
		t.Error("timeout must be retryable")
	}
}

func TestBadParamsArePermanent(t *testing.T) {
	flaky := task.Flaky(func() float64 { return 0.99 })
	tests := []struct {
		name  string
		h     task.Handler
		input string
	}{
		{"sleep: not a duration", task.Sleep, `{"duration":5}`},
		{"sleep: negative", task.Sleep, `{"duration":"-1s"}`},
		{"sleep: unknown field", task.Sleep, `{"durration":"1s"}`},
		{"sleep: trailing data", task.Sleep, `{"duration":"1s"} {}`},
		{"flaky: probability > 1", flaky, `{"failure_probability":1.5}`},
		{"flaky: probability < 0", flaky, `{"failure_probability":-0.1}`},
		{"flaky: malformed", flaky, `{`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := tt.h(t.Context(), newTask(tt.input))
			if !retry.IsPermanent(err) {
				t.Errorf("error = %v, want a permanent error", err)
			}
		})
	}
}

func TestFlaky(t *testing.T) {
	tests := []struct {
		name     string
		input    string
		roll     float64 // what the injected random source returns
		wantFail bool
	}{
		{"default 0.5, roll below", ``, 0.49, true},
		{"default 0.5, roll at", ``, 0.5, false},
		{"p=0 never fails", `{"failure_probability":0}`, 0, false},
		{"p=1 always fails", `{"failure_probability":1}`, 0.999, true},
		{"p=0.3, roll above", `{"failure_probability":0.3}`, 0.3, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := task.Flaky(func() float64 { return tt.roll })
			tk := newTask(tt.input)
			tk.Attempt = 3
			out, err := h(t.Context(), tk)
			if tt.wantFail {
				if !errors.Is(err, task.ErrFlaky) || retry.IsPermanent(err) {
					t.Errorf("error = %v, want retryable ErrFlaky", err)
				}
				return
			}
			if err != nil || string(out) != `{"attempt":3}` {
				t.Errorf("= (%s, %v), want ({\"attempt\":3}, nil)", out, err)
			}
		})
	}
}

func TestAlwaysFailPermanent(t *testing.T) {
	_, err := task.AlwaysFailPermanent(t.Context(), newTask(""))
	if !retry.IsPermanent(err) || !errors.Is(err, task.ErrAlwaysFail) {
		t.Errorf("error = %v, want permanent ErrAlwaysFail", err)
	}
}

func TestLogNeverNil(t *testing.T) {
	var tk task.Task
	tk.Log().Info("must not panic")
}
