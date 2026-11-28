package task

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
)

// ErrUnknownType is returned by Lookup for a task_type with no handler.
//
// It is not marked permanent: in a fleet where workers register different
// handlers (or during a rolling deploy), another worker may know the type.
// The caller decides what to do with it.
var ErrUnknownType = errors.New("unknown task type")

// Registry maps task_type strings to handlers. It is safe for concurrent
// use; in practice it is filled at startup and only read afterwards.
type Registry struct {
	mu       sync.RWMutex
	handlers map[string]Handler
}

// NewRegistry returns an empty registry.
func NewRegistry() *Registry {
	return &Registry{handlers: make(map[string]Handler)}
}

// Register adds h under taskType.
//
// It panics on an empty type, a nil handler, or a type that is already
// registered. All three are programming errors in startup code, and failing
// at startup beats a worker that silently runs the wrong handler (or none).
// This is the same convention as http.ServeMux.Handle.
func (r *Registry) Register(taskType string, h Handler) {
	if taskType == "" {
		panic("task: Register with empty task type")
	}
	if h == nil {
		panic(fmt.Sprintf("task: Register %q with nil handler", taskType))
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, dup := r.handlers[taskType]; dup {
		panic(fmt.Sprintf("task: Register called twice for type %q", taskType))
	}
	r.handlers[taskType] = h
}

// Lookup returns the handler for taskType, or an error wrapping
// ErrUnknownType. It never returns a nil handler with a nil error.
func (r *Registry) Lookup(taskType string) (Handler, error) {
	r.mu.RLock()
	h, ok := r.handlers[taskType]
	r.mu.RUnlock()
	if !ok {
		return nil, fmt.Errorf("%w: %q", ErrUnknownType, taskType)
	}
	return h, nil
}

// Types returns the registered task types, sorted. Useful for startup logs
// and for rejecting definitions that use types no worker knows.
func (r *Registry) Types() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return slices.Sorted(maps.Keys(r.handlers))
}
