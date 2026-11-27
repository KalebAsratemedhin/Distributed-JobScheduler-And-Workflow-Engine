package dag

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"time"
)

// Workflow is a named DAG of tasks, as submitted by a user.
type Workflow struct {
	Name  string     `json:"name"`
	Tasks []TaskSpec `json:"tasks"`
}

// TaskSpec is one node of the DAG.
type TaskSpec struct {
	// Name is unique within the workflow and is what DependsOn refers to.
	Name string `json:"name"`

	// Type selects the handler in the task registry (e.g. "echo", "sleep").
	Type string `json:"type"`

	// DependsOn lists the names of tasks that must succeed before this one runs.
	DependsOn []string `json:"depends_on,omitempty"`

	// Retry is optional. Nil means a single attempt with no retries.
	Retry *RetryPolicy `json:"retry,omitempty"`

	// Timeout is the maximum execution time of one attempt. Required, > 0.
	Timeout Duration `json:"timeout"`

	// Params is static, handler-specific configuration (e.g. sleep duration).
	// It is opaque to this package.
	Params json.RawMessage `json:"params,omitempty"`
}

// RetryPolicy describes how a failed task is retried. The delay computation
// itself lives in internal/retry; this is only the user-facing shape.
type RetryPolicy struct {
	// MaxAttempts counts the first attempt too, so 1 means "never retry".
	MaxAttempts int      `json:"max_attempts"`
	BaseDelay   Duration `json:"base_delay"`
	MaxDelay    Duration `json:"max_delay"`
}

// Duration is a time.Duration that encodes to and from JSON as a Go duration
// string ("1.5s", "2m"). Plain time.Duration would encode as nanoseconds,
// which nobody wants to write by hand.
type Duration time.Duration

// MarshalJSON encodes the duration as a string such as "30s".
func (d Duration) MarshalJSON() ([]byte, error) {
	return json.Marshal(time.Duration(d).String())
}

// UnmarshalJSON accepts only duration strings, e.g. "500ms" or "1m30s".
func (d *Duration) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err != nil {
		return fmt.Errorf("duration must be a string like \"30s\", got %s", b)
	}
	v, err := time.ParseDuration(s)
	if err != nil {
		return fmt.Errorf("invalid duration %q: %w", s, err)
	}
	*d = Duration(v)
	return nil
}

// Parse decodes a workflow from JSON and validates it. Every error it returns
// is caused by the input, so callers can map any error to a 400. Validation
// failures are *ValidationError.
//
// Unknown fields are rejected so that typos like "depends-on" fail loudly
// instead of silently producing a DAG with no edges.
func Parse(data []byte) (*Workflow, error) {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()

	var wf Workflow
	if err := dec.Decode(&wf); err != nil {
		return nil, fmt.Errorf("invalid workflow JSON: %w", err)
	}
	// Decode stops after the first value; anything after it is a mistake.
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return nil, errors.New("invalid workflow JSON: unexpected data after the workflow object")
	}

	if err := wf.Validate(); err != nil {
		return nil, err
	}
	return &wf, nil
}
