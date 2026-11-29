package worker

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/retry"
	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/store"
	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/task"
)

// report is one result the executor sent to the store.
type report struct {
	Kind      string // complete, fail, release
	TaskName  string
	Output    string
	ErrText   string
	Permanent bool
}

// fakeStore hands out a fixed queue of tasks and records every report.
type fakeStore struct {
	mu       sync.Mutex
	queue    []store.ClaimedTask
	names    map[uuid.UUID]string
	reports  []report
	limits   []int // the limit of every Claim call
	claimErr error
	lost     bool // report ErrLostOwnership for every transition
	done     chan struct{}
	want     int // close done after this many reports

	// heartbeat, if set, decides each Heartbeat call; by default every
	// lease is renewed.
	heartbeat  func(leases []store.Lease) ([]uuid.UUID, error)
	heartbeats int
	// transientFails makes this many reports fail with a plain (retryable)
	// error before they start succeeding.
	transientFails int
}

func newFakeStore(want int, tasks ...store.ClaimedTask) *fakeStore {
	f := &fakeStore{names: map[uuid.UUID]string{}, done: make(chan struct{}), want: want}
	for _, t := range tasks {
		f.names[t.ID] = t.Name
		f.queue = append(f.queue, t)
	}
	return f
}

func (f *fakeStore) Claim(_ context.Context, _ string, limit int, _ time.Duration) ([]store.ClaimedTask, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.limits = append(f.limits, limit)
	if f.claimErr != nil {
		return nil, f.claimErr
	}
	n := min(limit, len(f.queue))
	out := f.queue[:n:n]
	f.queue = f.queue[n:]
	return out, nil
}

func (f *fakeStore) Heartbeat(_ context.Context, _ string, leases []store.Lease, _ time.Duration) ([]uuid.UUID, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.heartbeats++
	if f.heartbeat != nil {
		return f.heartbeat(leases)
	}
	var ids []uuid.UUID
	for _, l := range leases {
		ids = append(ids, l.AttemptID)
	}
	return ids, nil
}

func (f *fakeStore) record(r report) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.transientFails > 0 {
		f.transientFails--
		return errors.New("connection reset by peer")
	}
	f.reports = append(f.reports, r)
	if len(f.reports) == f.want {
		close(f.done)
	}
	if f.lost {
		return store.ErrLostOwnership
	}
	return nil
}

func (f *fakeStore) Complete(_ context.Context, id, _ uuid.UUID, out json.RawMessage) (store.Outcome, error) {
	return store.Outcome{State: store.TaskSucceeded}, f.record(report{Kind: "complete", TaskName: f.names[id], Output: string(out)})
}

func (f *fakeStore) Fail(_ context.Context, id, _ uuid.UUID, errText string, permanent bool) (store.Outcome, error) {
	return store.Outcome{State: store.TaskFailed}, f.record(report{Kind: "fail", TaskName: f.names[id], ErrText: errText, Permanent: permanent})
}

func (f *fakeStore) Release(_ context.Context, id, _ uuid.UUID) error {
	return f.record(report{Kind: "release", TaskName: f.names[id]})
}

func claimed(name, typ string, input string) store.ClaimedTask {
	c := store.ClaimedTask{
		ID: uuid.New(), RunID: uuid.New(), Name: name, Type: typ,
		AttemptID: uuid.New(), Attempt: 1, MaxAttempts: 1, Timeout: time.Second,
	}
	if input != "" {
		c.Input = json.RawMessage(input)
	}
	return c
}

func testRegistry() *task.Registry {
	r := task.NewRegistry()
	task.RegisterDemo(r)
	r.Register("boom", func(context.Context, *task.Task) (json.RawMessage, error) { panic("kaboom") })
	r.Register("plain_error", func(context.Context, *task.Task) (json.RawMessage, error) {
		return nil, errors.New("upstream 503")
	})
	r.Register("ignores_deadline", func(ctx context.Context, _ *task.Task) (json.RawMessage, error) {
		<-ctx.Done()
		return nil, errors.New("gave up")
	})
	r.Register("binary_error", func(context.Context, *task.Task) (json.RawMessage, error) {
		return nil, errors.New("bad\x00bytes \xff and " + strings.Repeat("é", maxErrorText))
	})
	return r
}

func newExecutor(f *fakeStore, concurrency int) *Executor {
	return New(f, testRegistry(), Config{
		WorkerID: "w1", Concurrency: concurrency, Lease: time.Minute, PollInterval: 5 * time.Millisecond,
	}, slog.New(slog.DiscardHandler))
}

// runUntilReported runs the executor until the fake has its reports, then
// shuts it down and waits for Run to return.
func runUntilReported(t *testing.T, e *Executor, f *fakeStore) []report {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	ret := make(chan error, 1)
	go func() { ret <- e.Run(ctx) }()

	select {
	case <-f.done:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for reports")
	}
	cancel()
	if err := <-ret; err != nil {
		t.Fatalf("Run: %v", err)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.reports
}

func byName(reports []report) map[string]report {
	m := map[string]report{}
	for _, r := range reports {
		m[r.TaskName] = r
	}
	return m
}

func TestResultsMapToTransitions(t *testing.T) {
	timeout := claimed("timeout", "ignores_deadline", "")
	timeout.Timeout = 20 * time.Millisecond

	f := newFakeStore(7,
		claimed("echo", "echo", `{"x":1}`),
		claimed("retryable", "plain_error", ""),
		claimed("permanent", "always_fail_permanent", ""),
		claimed("panic", "boom", ""),
		claimed("unknown", "no_such_type", ""),
		claimed("bad_params", "sleep", `{"duration":5}`),
		timeout,
	)
	got := byName(runUntilReported(t, newExecutor(f, 8), f))

	tests := []struct {
		name      string
		kind      string
		permanent bool
		errHas    string
	}{
		{"echo", "complete", false, ""},
		{"retryable", "fail", false, "upstream 503"},
		{"permanent", "fail", true, "simulated permanent failure"},
		{"panic", "fail", false, "panic: kaboom"},
		{"unknown", "fail", false, "unknown task type"},
		{"bad_params", "fail", true, "invalid params"},
		{"timeout", "fail", false, "timed out after 20ms"},
	}
	for _, tt := range tests {
		r, ok := got[tt.name]
		if !ok {
			t.Errorf("%s: no report", tt.name)
			continue
		}
		if r.Kind != tt.kind || r.Permanent != tt.permanent || !strings.Contains(r.ErrText, tt.errHas) {
			t.Errorf("%s: report %+v, want kind=%s permanent=%v error containing %q", tt.name, r, tt.kind, tt.permanent, tt.errHas)
		}
	}
	if out := got["echo"].Output; out != `{"x":1}` {
		t.Errorf("echo output = %s", out)
	}
	// The panic's stack trace is recorded, pointing at the handler.
	if !strings.Contains(got["panic"].ErrText, "executor_test.go") {
		t.Errorf("panic report has no stack: %q", got["panic"].ErrText)
	}
}

func TestErrorTextIsStorable(t *testing.T) {
	f := newFakeStore(1, claimed("bin", "binary_error", ""))
	r := runUntilReported(t, newExecutor(f, 1), f)[0]
	if strings.Contains(r.ErrText, "\x00") {
		t.Error("NUL byte kept")
	}
	if !strings.HasSuffix(r.ErrText, "(truncated)") || len(r.ErrText) > maxErrorText+32 {
		t.Errorf("not truncated: %d bytes", len(r.ErrText))
	}
	if !utf8Valid(r.ErrText) {
		t.Error("invalid UTF-8 kept")
	}
}

func utf8Valid(s string) bool { return strings.ToValidUTF8(s, "") == s }

// Shutdown cancels in-flight handlers; their tasks are released, not failed.
func TestShutdownReleasesInFlightTasks(t *testing.T) {
	long := claimed("long", "sleep", `{"duration":"1h"}`)
	long.Timeout = time.Hour
	f := newFakeStore(1, long)
	e := newExecutor(f, 1)

	ctx, cancel := context.WithCancel(t.Context())
	ret := make(chan error, 1)
	go func() { ret <- e.Run(ctx) }()

	// Wait until the task has been claimed, then shut down.
	deadline := time.After(5 * time.Second)
	for {
		f.mu.Lock()
		taken := len(f.queue) == 0
		f.mu.Unlock()
		if taken {
			break
		}
		select {
		case <-deadline:
			t.Fatal("task never claimed")
		case <-time.After(time.Millisecond):
		}
	}
	cancel()
	select {
	case <-ret:
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not return after cancel")
	}

	if len(f.reports) != 1 || f.reports[0].Kind != "release" {
		t.Errorf("reports = %+v, want one release", f.reports)
	}
}

func TestNeverClaimsMoreThanFreeSlots(t *testing.T) {
	const concurrency = 3
	var running, peak atomic.Int32
	reg := task.NewRegistry()
	reg.Register("slow", func(ctx context.Context, _ *task.Task) (json.RawMessage, error) {
		n := running.Add(1)
		for {
			p := peak.Load()
			if n <= p || peak.CompareAndSwap(p, n) {
				break
			}
		}
		time.Sleep(10 * time.Millisecond)
		running.Add(-1)
		return nil, nil
	})

	var tasks []store.ClaimedTask
	for i := range 12 {
		tasks = append(tasks, claimed(string(rune('a'+i)), "slow", ""))
	}
	f := newFakeStore(len(tasks), tasks...)
	e := New(f, reg, Config{WorkerID: "w", Concurrency: concurrency, Lease: time.Minute, PollInterval: time.Millisecond},
		slog.New(slog.DiscardHandler))
	reports := runUntilReported(t, e, f)

	if len(reports) != len(tasks) {
		t.Fatalf("%d reports, want %d", len(reports), len(tasks))
	}
	if p := peak.Load(); p > concurrency {
		t.Errorf("peak concurrency %d, want <= %d", p, concurrency)
	}
	for _, l := range f.limits {
		if l < 1 || l > concurrency {
			t.Errorf("Claim called with limit %d", l)
		}
	}
}

// Lost ownership and a failing claim are logged, not fatal: the loop keeps going.
func TestStoreErrorsDontStopTheLoop(t *testing.T) {
	f := newFakeStore(2, claimed("a", "echo", ""), claimed("b", "echo", ""))
	f.lost = true
	if got := runUntilReported(t, newExecutor(f, 1), f); len(got) != 2 {
		t.Errorf("reports = %+v, want both tasks reported", got)
	}

	f = newFakeStore(1)
	f.claimErr = errors.New("db down")
	e := newExecutor(f, 1)
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	if err := e.Run(ctx); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if n := len(f.limits); n < 2 {
		t.Errorf("Claim called %d times, want the loop to keep polling", n)
	}
}

// Sanity: retry.IsPermanent survives the executor's timeout wrapping.
func TestTimeoutWrapKeepsPermanent(t *testing.T) {
	reg := task.NewRegistry()
	reg.Register("perm_after_deadline", func(ctx context.Context, _ *task.Task) (json.RawMessage, error) {
		<-ctx.Done()
		return nil, retry.Permanent(errors.New("nope"))
	})
	c := claimed("p", "perm_after_deadline", "")
	c.Timeout = 10 * time.Millisecond
	f := newFakeStore(1, c)
	e := New(f, reg, Config{WorkerID: "w", Concurrency: 1, Lease: time.Minute, PollInterval: time.Millisecond}, slog.New(slog.DiscardHandler))
	r := runUntilReported(t, e, f)[0]
	if !r.Permanent || !strings.Contains(r.ErrText, "timed out") {
		t.Errorf("report = %+v, want permanent with the timeout noted", r)
	}
}
