package scheduler

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/store"
)

// fakeElectorStore is an in-memory lease with switches to make renewals
// fail or hang.
type fakeElectorStore struct {
	mu        sync.Mutex
	holder    string
	epoch     int64
	acquire   bool    // AcquireLeadership succeeds
	renewErr  error   // returned by RenewLeadership
	renewHang bool    // RenewLeadership blocks until its ctx is done
	resigned  []int64 // epochs passed to ResignLeadership
	renews    int
}

func (f *fakeElectorStore) AcquireLeadership(_ context.Context, _, holder string, _ time.Duration) (int64, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if !f.acquire {
		return 0, false, nil
	}
	f.holder, f.epoch = holder, f.epoch+1
	return f.epoch, true, nil
}

func (f *fakeElectorStore) RenewLeadership(ctx context.Context, _, _ string, _ int64, _ time.Duration) error {
	f.mu.Lock()
	f.renews++
	hang, err := f.renewHang, f.renewErr
	f.mu.Unlock()
	if hang {
		<-ctx.Done()
		return ctx.Err()
	}
	return err
}

func (f *fakeElectorStore) ResignLeadership(_ context.Context, _, _ string, epoch int64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.resigned = append(f.resigned, epoch)
	return nil
}

func (f *fakeElectorStore) set(fn func(f *fakeElectorStore)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	fn(f)
}

// term is one OnElected call as seen by the test.
type term struct {
	epoch int64
	ctx   context.Context
}

const (
	testLease = 150 * time.Millisecond
	testRenew = 30 * time.Millisecond
)

// startElector runs an elector over f in the background. Every term is sent
// on the returned channel. stop cancels Run and waits for it.
func startElector(t *testing.T, f *fakeElectorStore) (e *Elector, terms <-chan term, stop func()) {
	t.Helper()
	ch := make(chan term, 10)
	e = NewElector(f, ElectorConfig{
		Name: "test", NodeID: "node-a", Lease: testLease, RenewInterval: testRenew,
	}, func(ctx context.Context, epoch int64) {
		ch <- term{epoch, ctx}
		<-ctx.Done()
	}, slog.New(slog.DiscardHandler))

	ctx, cancel := context.WithCancel(t.Context())
	ret := make(chan error, 1)
	go func() { ret <- e.Run(ctx) }()
	stopped := false
	stop = func() {
		if stopped {
			return
		}
		stopped = true
		cancel()
		select {
		case err := <-ret:
			if err != nil {
				t.Errorf("Run: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("Run did not return")
		}
	}
	t.Cleanup(stop)
	return e, ch, stop
}

func nextTerm(t *testing.T, terms <-chan term) term {
	t.Helper()
	select {
	case tm := <-terms:
		return tm
	case <-time.After(5 * time.Second):
		t.Fatal("no term started")
		return term{}
	}
}

// waitDone waits for a term's context to end and returns how long that took
// and the cause.
func waitDone(t *testing.T, tm term) (time.Duration, error) {
	t.Helper()
	start := time.Now()
	select {
	case <-tm.ctx.Done():
		return time.Since(start), context.Cause(tm.ctx)
	case <-time.After(5 * time.Second):
		t.Fatal("leadership context was not cancelled")
		return 0, nil
	}
}

func TestElectorStaysLeaderWhileRenewing(t *testing.T) {
	f := &fakeElectorStore{acquire: true}
	e, terms, _ := startElector(t, f)

	tm := nextTerm(t, terms)
	if tm.epoch != 1 {
		t.Fatalf("epoch = %d, want 1", tm.epoch)
	}
	// Several leases long: renewals must keep extending the local deadline.
	time.Sleep(4 * testLease)
	if err := tm.ctx.Err(); err != nil {
		t.Fatalf("leadership context ended while renewals succeed: %v", context.Cause(tm.ctx))
	}
	if epoch, ok := e.Leader(); !ok || epoch != 1 {
		t.Errorf("Leader() = %d, %v; want 1, true", epoch, ok)
	}
}

// A renewal that finds the term over cancels leadership at once, and the
// elector goes back to campaigning (here, winning a new epoch).
func TestElectorStepsDownWhenRenewalRejected(t *testing.T) {
	f := &fakeElectorStore{acquire: true}
	_, terms, _ := startElector(t, f)
	first := nextTerm(t, terms)

	f.set(func(f *fakeElectorStore) { f.renewErr = store.ErrLostOwnership })
	elapsed, cause := waitDone(t, first)
	if !errors.Is(cause, ErrLeadershipLost) {
		t.Errorf("cause = %v, want ErrLeadershipLost", cause)
	}
	if elapsed > testLease {
		t.Errorf("stepped down after %s, want within one renew interval", elapsed)
	}

	f.set(func(f *fakeElectorStore) { f.renewErr = nil })
	if second := nextTerm(t, terms); second.epoch != first.epoch+1 {
		t.Errorf("re-elected with epoch %d, want %d", second.epoch, first.epoch+1)
	}
}

// With renewals failing (database errors) or hanging, leadership ends at the
// local deadline: one lease after the last successful renewal was sent.
func TestElectorStepsDownAtLocalDeadline(t *testing.T) {
	for _, tc := range []struct {
		name   string
		break_ func(f *fakeElectorStore)
	}{
		{"renew errors", func(f *fakeElectorStore) { f.renewErr = errors.New("connection refused") }},
		{"renew hangs", func(f *fakeElectorStore) { f.renewHang = true }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := &fakeElectorStore{acquire: true}
			e, terms, _ := startElector(t, f)
			tm := nextTerm(t, terms)

			// Stop re-acquiring too, so we observe the standby state.
			f.set(func(f *fakeElectorStore) { tc.break_(f); f.acquire = false })
			broke := time.Now()
			_, cause := waitDone(t, tm)
			elapsed := time.Since(broke)
			if !errors.Is(cause, ErrLeaseExpired) {
				t.Errorf("cause = %v, want ErrLeaseExpired", cause)
			}
			// The last good renewal was sent at most one renew interval
			// before we broke the store, so the deadline falls in
			// (lease - renew, lease].
			if elapsed > testLease+50*time.Millisecond {
				t.Errorf("stepped down %s after renewals stopped, want <= %s", elapsed, testLease)
			}
			waitFor(t, "Leader() to report standby", func() bool { _, ok := e.Leader(); return !ok })
		})
	}
}

func TestElectorResignsOnShutdown(t *testing.T) {
	f := &fakeElectorStore{acquire: true}
	e, terms, stop := startElector(t, f)
	tm := nextTerm(t, terms)

	stop()
	if cause := context.Cause(tm.ctx); !errors.Is(cause, context.Canceled) {
		t.Errorf("cause = %v, want context.Canceled (from Run's context)", cause)
	}
	f.mu.Lock()
	resigned := f.resigned
	f.mu.Unlock()
	if len(resigned) != 1 || resigned[0] != tm.epoch {
		t.Errorf("resigned = %v, want [%d]", resigned, tm.epoch)
	}
	if _, ok := e.Leader(); ok {
		t.Error("Leader() still true after Run returned")
	}
}

func TestElectorStandbyNeverCallsBack(t *testing.T) {
	f := &fakeElectorStore{acquire: false}
	e, terms, _ := startElector(t, f)
	select {
	case tm := <-terms:
		t.Fatalf("became leader of epoch %d without acquiring", tm.epoch)
	case <-time.After(3 * testRenew):
	}
	if _, ok := e.Leader(); ok {
		t.Error("Leader() = true for a standby")
	}
}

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
