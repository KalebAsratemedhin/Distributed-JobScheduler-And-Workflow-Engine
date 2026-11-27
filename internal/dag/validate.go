package dag

import (
	"fmt"
	"strings"
)

// Problem is one thing wrong with a workflow definition.
type Problem struct {
	// Task is the offending task's name, or empty for workflow-level problems.
	Task    string `json:"task,omitempty"`
	Message string `json:"message"`
}

// ValidationError reports every problem found, not just the first, so a user
// can fix their definition in one round trip. The API can serialize Problems
// directly.
type ValidationError struct {
	Problems []Problem
}

func (e *ValidationError) Error() string {
	parts := make([]string, len(e.Problems))
	for i, p := range e.Problems {
		if p.Task != "" {
			parts[i] = fmt.Sprintf("task %q: %s", p.Task, p.Message)
		} else {
			parts[i] = p.Message
		}
	}
	return "invalid workflow: " + strings.Join(parts, "; ")
}

// Validate checks that the workflow is a well-formed DAG: it has a name and at
// least one task, task names are unique, every dependency exists, no task
// depends on itself, and there are no cycles. It also checks per-task fields
// (type, timeout, retry policy).
//
// It does not check that task types are registered; that needs the task
// registry and belongs to the caller.
func (w *Workflow) Validate() error {
	var probs []Problem
	add := func(task, format string, args ...any) {
		probs = append(probs, Problem{Task: task, Message: fmt.Sprintf(format, args...)})
	}

	if strings.TrimSpace(w.Name) == "" {
		add("", "workflow name is required")
	}
	if len(w.Tasks) == 0 {
		add("", "workflow must have at least one task")
	}

	// Pass 1: names and per-task fields. Build the name set used by pass 2.
	names := make(map[string]bool, len(w.Tasks))
	for i, t := range w.Tasks {
		if strings.TrimSpace(t.Name) == "" {
			add("", "task #%d has no name", i+1)
			continue
		}
		if names[t.Name] {
			add(t.Name, "duplicate task name")
		}
		names[t.Name] = true

		if strings.TrimSpace(t.Type) == "" {
			add(t.Name, "type is required")
		}
		if t.Timeout <= 0 {
			add(t.Name, "timeout must be positive")
		}
		if r := t.Retry; r != nil {
			if r.MaxAttempts < 1 {
				add(t.Name, "retry.max_attempts must be at least 1")
			}
			if r.BaseDelay < 0 {
				add(t.Name, "retry.base_delay must not be negative")
			}
			if r.MaxDelay < r.BaseDelay {
				add(t.Name, "retry.max_delay must be >= retry.base_delay")
			}
		}
	}

	// Pass 2: edges. Needs the complete name set, since a dependency may be
	// declared later in the list than the task that uses it.
	for _, t := range w.Tasks {
		seen := make(map[string]bool, len(t.DependsOn))
		for _, dep := range t.DependsOn {
			switch {
			case dep == t.Name:
				add(t.Name, "depends on itself")
			case seen[dep]:
				// A repeated edge would make pending_parents disagree with the
				// number of task_dependencies rows.
				add(t.Name, "lists dependency %q more than once", dep)
			case !names[dep]:
				add(t.Name, "depends on unknown task %q", dep)
			}
			seen[dep] = true
		}
	}

	// Cycle detection assumes unique names and resolvable edges, so only run
	// it on a structurally sound graph.
	if len(probs) == 0 {
		if _, cycle := w.kahn(); cycle != nil {
			add(cycle[0], "dependency cycle: %s", strings.Join(cycle, " -> "))
		}
	}

	if len(probs) > 0 {
		return &ValidationError{Problems: probs}
	}
	return nil
}
