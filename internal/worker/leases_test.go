package worker

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/store"
	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/task"
)

// waitFor polls cond until it holds or 5s pass.
func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// causeRegistry has one task type, "watch", that blocks until its context
// is done and sends the cancellation cause on causes.
func causeRegistry(causes chan<- error) *task.Registry {
	reg := task.NewRegistry()
	reg.Register("watch", func(ctx context.Context, _ *task.Task) (json.RawMessage, error) {
		<-ctx.Done()
		causes <- context.Cause(ctx)
		return nil, ctx.Err()
	})
	return reg
}

func longTask(name, typ string) store.ClaimedTask {
	c := claimed(name, typ, "")
	c.Timeout = time.Hour
	return c
}

// startExecutor runs e in the background; the returned stop cancels it and
// waits for Run to return.
func startExecutor(t *testing.T, e *Executor) (stop func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	ret := make(chan error, 1)
	go func() { ret <- e.Run(ctx) }()
	return func() {
		cancel()
		select {
		case err := <-ret:
			if err != nil {
				t.Errorf("Run: %v", err)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("Run did not return")
		}
	}
}

func (f *fakeStore) snapshot() (reports []report, heartbeats int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]report(nil), f.reports...), f.heartbeats
}

// A heartbeat that comes back without the task means the reaper took it
// back: the handler is cancelled with ErrLeaseLost and nothing is reported.
func TestLeaseLostCancelsHandlerWithoutReport(t *testing.T) {
	causes := make(chan error, 1)
	f := newFakeStore(1, longTask("t", "watch"))
	f.heartbeat = func([]store.Lease) ([]uuid.UUID, error) { return nil, nil } // renews nothing
	e := New(f, causeRegistry(causes), Config{
		WorkerID: "w", Concurrency: 1, Lease: time.Minute, HeartbeatInterval: 10 * time.Millisecond,
		PollInterval: time.Millisecond,
	}, slog.New(slog.DiscardHandler))
	stop := startExecutor(t, e)

	select {
	case cause := <-causes:
		if !errors.Is(cause, ErrLeaseLost) {
			t.Errorf("cause = %v, want ErrLeaseLost", cause)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("handler was not cancelled")
	}
	waitFor(t, "task to leave the tracker", func() bool { return e.inflight.len() == 0 })
	stop()

	if reports, _ := f.snapshot(); len(reports) != 0 {
		t.Errorf("reports = %+v, want none (another worker owns the task)", reports)
	}
	if s := e.Stats(); s.LeasesLost != 1 {
		t.Errorf("LeasesLost = %d, want 1", s.LeasesLost)
	}
}

// D9: with the database unreachable, a task is cancelled once a whole lease
// has passed since the last successful renewal was sent (here: the claim),
// not later.
func TestFailingHeartbeatsHitTheLocalDeadline(t *testing.T) {
	const lease = 150 * time.Millisecond
	causes := make(chan error, 1)
	f := newFakeStore(1, longTask("t", "watch"))
	f.heartbeat = func([]store.Lease) ([]uuid.UUID, error) { return nil, errors.New("db unreachable") }
	e := New(f, causeRegistry(causes), Config{
		WorkerID: "w", Concurrency: 1, Lease: lease, HeartbeatInterval: 40 * time.Millisecond,
		PollInterval: time.Millisecond,
	}, slog.New(slog.DiscardHandler))
	start := time.Now()
	stop := startExecutor(t, e)
	defer stop()

	select {
	case cause := <-causes:
		elapsed := time.Since(start)
		if !errors.Is(cause, ErrLeaseLost) {
			t.Errorf("cause = %v, want ErrLeaseLost", cause)
		}
		// The deadline is measured from the claim, which happens just after
		// start: never before one lease, and promptly after it.
		if elapsed < lease || elapsed > lease+time.Second {
			t.Errorf("cancelled after %s, want just over %s", elapsed, lease)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("handler was not cancelled")
	}
	if s := e.Stats(); s.HeartbeatFailures < 1 || s.LeasesLost != 1 {
		t.Errorf("stats = %+v, want heartbeat failures and one lost lease", s)
	}
}

// A task that runs for many lease durations keeps its lease as long as
// heartbeats succeed.
func TestHeartbeatsKeepALongTaskAlive(t *testing.T) {
	c := claimed("long", "sleep", `{"duration":"400ms"}`)
	f := newFakeStore(1, c)
	e := New(f, testRegistry(), Config{
		WorkerID: "w", Concurrency: 1, Lease: 90 * time.Millisecond, HeartbeatInterval: 30 * time.Millisecond,
		PollInterval: time.Millisecond,
	}, slog.New(slog.DiscardHandler))
	reports := runUntilReported(t, e, f)

	if len(reports) != 1 || reports[0].Kind != "complete" {
		t.Errorf("reports = %+v, want one complete", reports)
	}
	if _, hb := f.snapshot(); hb < 5 {
		t.Errorf("%d heartbeats, want several over a 400ms task", hb)
	}
	if s := e.Stats(); s.LeasesLost != 0 {
		t.Errorf("LeasesLost = %d, want 0", s.LeasesLost)
	}
}

// On shutdown, a task that finishes within the grace period is completed
// normally, and keeps being heartbeated while it does.
func TestShutdownLetsTasksFinishWithinGrace(t *testing.T) {
	c := claimed("short", "sleep", `{"duration":"300ms"}`)
	f := newFakeStore(1, c)
	e := New(f, testRegistry(), Config{
		WorkerID: "w", Concurrency: 1, Lease: 90 * time.Millisecond, HeartbeatInterval: 30 * time.Millisecond,
		PollInterval: time.Millisecond, ShutdownGrace: 5 * time.Second,
	}, slog.New(slog.DiscardHandler))
	stop := startExecutor(t, e)
	waitFor(t, "claim", func() bool { return e.inflight.len() == 1 })
	stop() // returns only after the task is done

	reports, hb := f.snapshot()
	if len(reports) != 1 || reports[0].Kind != "complete" {
		t.Errorf("reports = %+v, want one complete (not a release)", reports)
	}
	if hb < 3 {
		t.Errorf("%d heartbeats, want them to continue during the grace period", hb)
	}
	if s := e.Stats(); s.LeasesLost != 0 {
		t.Errorf("LeasesLost = %d, want 0", s.LeasesLost)
	}
}

// A task still running when the grace period ends is cancelled with
// ErrShuttingDown and released.
func TestShutdownReleasesTasksAfterGrace(t *testing.T) {
	const grace = 100 * time.Millisecond
	causes := make(chan error, 1)
	f := newFakeStore(1, longTask("t", "watch"))
	e := New(f, causeRegistry(causes), Config{
		WorkerID: "w", Concurrency: 1, Lease: time.Minute, PollInterval: time.Millisecond, ShutdownGrace: grace,
	}, slog.New(slog.DiscardHandler))
	stop := startExecutor(t, e)
	waitFor(t, "claim", func() bool { return e.inflight.len() == 1 })
	start := time.Now()
	stop()

	if elapsed := time.Since(start); elapsed < grace {
		t.Errorf("Run returned after %s, before the %s grace period", elapsed, grace)
	}
	if cause := <-causes; !errors.Is(cause, ErrShuttingDown) {
		t.Errorf("cause = %v, want ErrShuttingDown", cause)
	}
	if reports, _ := f.snapshot(); len(reports) != 1 || reports[0].Kind != "release" {
		t.Errorf("reports = %+v, want one release", reports)
	}
}

// A database blip during the result report doesn't lose the result.
func TestTransientReportErrorsAreRetried(t *testing.T) {
	f := newFakeStore(1, claimed("e", "echo", `{"ok":true}`))
	f.transientFails = 2
	e := newExecutor(f, 1)
	reports := runUntilReported(t, e, f)
	if len(reports) != 1 || reports[0].Kind != "complete" {
		t.Errorf("reports = %+v, want one complete after retries", reports)
	}
	if s := e.Stats(); s.ZombieWritesRejected != 0 {
		t.Errorf("ZombieWritesRejected = %d, want 0", s.ZombieWritesRejected)
	}
}

// Rejected (zombie) writes are counted and never retried.
func TestZombieWritesAreCounted(t *testing.T) {
	f := newFakeStore(2, claimed("a", "echo", ""), claimed("b", "plain_error", ""))
	f.lost = true
	e := newExecutor(f, 2)
	if got := runUntilReported(t, e, f); len(got) != 2 {
		t.Fatalf("reports = %+v, want 2 (one try each)", got)
	}
	if s := e.Stats(); s.ZombieWritesRejected != 2 {
		t.Errorf("ZombieWritesRejected = %d, want 2", s.ZombieWritesRejected)
	}
}

func TestTrackerRenewal(t *testing.T) {
	tr := newTracker()
	base := time.Now()
	mk := func() *inflight {
		f := &inflight{
			lease:     store.Lease{TaskID: uuid.New(), AttemptID: uuid.New()},
			cancel:    func(error) {},
			leaseBase: base,
		}
		tr.add(f)
		return f
	}
	kept, dropped, reporting := mk(), mk(), mk()
	tr.markFinished(reporting.lease.AttemptID)

	sent := base.Add(time.Second)
	lost := tr.renewed(tr.leases(), []uuid.UUID{kept.lease.AttemptID}, sent)

	if len(lost) != 1 || lost[0] != dropped {
		t.Fatalf("lost = %v, want only the running task the DB didn't renew", lost)
	}
	if !kept.leaseBase.Equal(sent) {
		t.Errorf("renewed lease base = %v, want the send time", kept.leaseBase)
	}
	if reporting.lost {
		t.Error("a task in its result report was marked lost: its report decides")
	}
	// Lost tasks are no longer renewed.
	for _, l := range tr.leases() {
		if l == dropped.lease {
			t.Error("lost task still in the heartbeat set")
		}
	}
}

func TestTrackerDeadlines(t *testing.T) {
	tr := newTracker()
	const lease = time.Minute
	base := time.Now()
	old := &inflight{lease: store.Lease{AttemptID: uuid.New()}, leaseBase: base.Add(-2 * lease)}
	fresh := &inflight{lease: store.Lease{AttemptID: uuid.New()}, leaseBase: base}
	tr.add(old)
	tr.add(fresh)

	if d, ok := tr.earliestDeadline(lease); !ok || !d.Equal(old.leaseBase.Add(lease)) {
		t.Errorf("earliestDeadline = %v, %v; want the old task's", d, ok)
	}
	running, _ := tr.expired(base, lease)
	if len(running) != 1 || running[0] != old {
		t.Fatalf("expired = %v, want only the old task", running)
	}
	if running, _ := tr.expired(base, lease); len(running) != 0 {
		t.Error("an already-lost task expired twice")
	}
}
