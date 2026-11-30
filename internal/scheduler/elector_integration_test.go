//go:build integration

package scheduler

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/store"
	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/testdb"
)

// Two electors against one database: one leads, the other stands by; when
// the leader shuts down it resigns and the standby takes over with the next
// epoch well before a lease would have expired.
func TestElectorFailoverOnResign(t *testing.T) {
	s := store.New(testdb.New(t))
	const lease = 2 * time.Second

	start := func(node string) (*Elector, context.CancelFunc, <-chan struct{}) {
		e := NewElector(s, ElectorConfig{
			Name: SchedulerLease, NodeID: node, Lease: lease,
			RenewInterval: lease / 3, RetryInterval: 50 * time.Millisecond,
		}, nil, slog.New(slog.DiscardHandler))
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() { defer close(done); _ = e.Run(ctx) }()
		t.Cleanup(func() { cancel(); <-done })
		return e, cancel, done
	}

	a, stopA, doneA := start("a")
	waitFor(t, "a to lead", func() bool { _, ok := a.Leader(); return ok })
	b, _, _ := start("b")

	// b must stay standby for a while (several retry intervals).
	time.Sleep(300 * time.Millisecond)
	if _, ok := b.Leader(); ok {
		t.Fatal("b became leader while a holds the lease")
	}

	resigned := time.Now()
	stopA()
	<-doneA
	waitFor(t, "b to take over", func() bool { _, ok := b.Leader(); return ok })
	if took := time.Since(resigned); took >= lease {
		t.Errorf("takeover took %s, want well under the %s lease (a resigned)", took, lease)
	}
	if epoch, _ := b.Leader(); epoch != 2 {
		t.Errorf("b epoch = %d, want 2", epoch)
	}
}
