package task

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"time"

	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/dag"
	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/retry"
)

// Demo task types. They exist to exercise the engine (success, slow work,
// retries, permanent failure), not to do anything useful.
const (
	TypeEcho                = "echo"
	TypeSleep               = "sleep"
	TypeFlaky               = "flaky"
	TypeAlwaysFailPermanent = "always_fail_permanent"
)

// RegisterDemo registers the demo handlers on r.
func RegisterDemo(r *Registry) {
	r.Register(TypeEcho, Echo)
	r.Register(TypeSleep, Sleep)
	r.Register(TypeFlaky, Flaky(rand.Float64))
	r.Register(TypeAlwaysFailPermanent, AlwaysFailPermanent)
}

// Echo returns its input unchanged as its output. No input, no output.
func Echo(_ context.Context, t *Task) (json.RawMessage, error) {
	t.Log().Info("echo", "input", t.Input)
	return t.Input, nil
}

// SleepParams configures Sleep: {"duration": "2s"}.
type SleepParams struct {
	Duration dag.Duration `json:"duration"`
}

// Sleep waits for params.duration, or until ctx is done. Cancellation
// (timeout or shutdown) returns ctx's error, which is retryable: a timed-out
// attempt may well succeed next time.
//
// Output: {"slept": "<duration>"}.
func Sleep(ctx context.Context, t *Task) (json.RawMessage, error) {
	var p SleepParams
	if err := t.DecodeInput(&p); err != nil {
		return nil, err
	}
	d := time.Duration(p.Duration)
	if d < 0 {
		return nil, retry.Permanent(fmt.Errorf("sleep: duration must be >= 0, got %s", d))
	}

	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
	case <-ctx.Done():
		return nil, fmt.Errorf("sleep interrupted after part of %s: %w", d, context.Cause(ctx))
	}
	return json.Marshal(map[string]string{"slept": d.String()})
}

// FlakyParams configures Flaky: {"failure_probability": 0.3}.
type FlakyParams struct {
	// FailureProbability is in [0, 1]. A nil pointer means the default, 0.5;
	// a pointer distinguishes "not set" from an explicit 0.
	FailureProbability *float64 `json:"failure_probability"`
}

const defaultFailureProbability = 0.5

// ErrFlaky is the simulated, retryable failure returned by Flaky.
var ErrFlaky = errors.New("flaky: simulated transient failure")

// Flaky returns a handler that fails with a retryable error with probability
// failure_probability, and otherwise succeeds with {"attempt": N}.
//
// rand01 must return a value in [0, 1), like math/rand/v2.Float64, and be
// safe for concurrent use (the package-level rand.Float64 is; a shared
// *rand.Rand is not). Tests pass a fixed function to force each branch.
func Flaky(rand01 func() float64) Handler {
	return func(_ context.Context, t *Task) (json.RawMessage, error) {
		var p FlakyParams
		if err := t.DecodeInput(&p); err != nil {
			return nil, err
		}
		prob := defaultFailureProbability
		if p.FailureProbability != nil {
			prob = *p.FailureProbability
		}
		if prob < 0 || prob > 1 {
			return nil, retry.Permanent(fmt.Errorf("flaky: failure_probability must be in [0, 1], got %v", prob))
		}

		// rand01() is in [0, 1), so prob = 0 never fails and prob = 1
		// always fails.
		if rand01() < prob {
			t.Log().Info("flaky: failing", "attempt", t.Attempt, "failure_probability", prob)
			return nil, fmt.Errorf("attempt %d: %w", t.Attempt, ErrFlaky)
		}
		return json.Marshal(map[string]int{"attempt": t.Attempt})
	}
}

// ErrAlwaysFail is the error AlwaysFailPermanent wraps.
var ErrAlwaysFail = errors.New("always_fail_permanent: simulated permanent failure")

// AlwaysFailPermanent always fails with a permanent error, so the task goes
// to FAILED on its first attempt regardless of its retry policy and its
// descendants are skipped.
func AlwaysFailPermanent(_ context.Context, _ *Task) (json.RawMessage, error) {
	return nil, retry.Permanent(ErrAlwaysFail)
}

// decodeStrict unmarshals data into v, rejecting unknown fields and trailing
// data.
func decodeStrict(data []byte, v any) error {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		return err
	}
	if dec.More() {
		return errors.New("unexpected data after the params object")
	}
	return nil
}
