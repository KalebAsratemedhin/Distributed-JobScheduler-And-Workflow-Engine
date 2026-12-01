//go:build integration

package store_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/dag"
	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/store"
	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/testdb"
)

// fenceProbe is a scratch table the tests write to inside fenced
// transactions, to see which writes landed.
func fenceProbe(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	if _, err := pool.Exec(context.Background(), `CREATE TABLE fence_probe (epoch BIGINT NOT NULL)`); err != nil {
		t.Fatal(err)
	}
}

func probeWrite(f store.Fence) func(pgx.Tx) error {
	return func(tx pgx.Tx) error {
		_, err := tx.Exec(context.Background(), `INSERT INTO fence_probe (epoch) VALUES ($1)`, f.Epoch)
		return err
	}
}

func probeEpochs(t *testing.T, pool *pgxpool.Pool) []int64 {
	t.Helper()
	rows, err := pool.Query(context.Background(), `SELECT epoch FROM fence_probe ORDER BY epoch`)
	if err != nil {
		t.Fatal(err)
	}
	got, err := pgx.CollectRows(rows, pgx.RowTo[int64])
	if err != nil {
		t.Fatal(err)
	}
	return got
}

// The Step 3.2 test: A leads epoch 1, its lease expires, B takes over with
// epoch 2. A (a zombie that doesn't know yet) tries a fenced write: it is
// rejected, and its write never lands.
func TestFencedTxRejectsStaleLeader(t *testing.T) {
	pool := testdb.New(t)
	s := store.New(pool)
	ctx := context.Background()
	fenceProbe(t, pool)

	epochA, _ := acquire(t, s, "a")
	a := store.Fence{Name: leaderName, Holder: "a", Epoch: epochA}
	if err := s.WithLeaderTx(ctx, a, probeWrite(a)); err != nil {
		t.Fatalf("A's fenced write while leader: %v", err)
	}

	expireLeaderLease(t, pool)
	epochB, ok := acquire(t, s, "b")
	if !ok || epochB != 2 {
		t.Fatalf("b takeover = %d, %v", epochB, ok)
	}
	b := store.Fence{Name: leaderName, Holder: "b", Epoch: epochB}

	ran := false
	err := s.WithLeaderTx(ctx, a, func(tx pgx.Tx) error { ran = true; return probeWrite(a)(tx) })
	if !errors.Is(err, store.ErrNotLeader) {
		t.Fatalf("A's fenced write after takeover: %v, want ErrNotLeader", err)
	}
	if ran {
		t.Error("fn ran although the fence check failed")
	}
	if err := s.WithLeaderTx(ctx, b, probeWrite(b)); err != nil {
		t.Fatalf("B's fenced write: %v", err)
	}
	if got := probeEpochs(t, pool); len(got) != 2 || got[0] != 1 || got[1] != 2 {
		t.Errorf("writes that landed: epochs %v, want [1 2]", got)
	}

	// The right epoch with the wrong holder is rejected too: the fence is
	// the whole (name, holder, epoch) triple.
	if err := s.WithLeaderTx(ctx, store.Fence{Name: leaderName, Holder: "a", Epoch: epochB}, probeWrite(b)); !errors.Is(err, store.ErrNotLeader) {
		t.Errorf("wrong holder: %v, want ErrNotLeader", err)
	}
}

// A lease that lapsed with nobody taking over still fences its holder out:
// a leader that missed its renewals must not write, even in the gap before
// a standby notices.
func TestFencedTxRejectsLapsedLease(t *testing.T) {
	pool := testdb.New(t)
	s := store.New(pool)
	epoch, _ := acquire(t, s, "a")
	expireLeaderLease(t, pool)

	f := store.Fence{Name: leaderName, Holder: "a", Epoch: epoch}
	if err := s.WithLeaderTx(context.Background(), f, func(pgx.Tx) error { return nil }); !errors.Is(err, store.ErrNotLeader) {
		t.Errorf("fenced tx on a lapsed lease: %v, want ErrNotLeader", err)
	}
}

// FOR SHARE: a fenced transaction that passed its check holds off a
// takeover until it commits, even if the lease expires in the meantime. So
// there is no moment where the old leader's write and the new leader's term
// overlap: the takeover is ordered after the commit.
func TestFencedTxBlocksTakeoverUntilCommit(t *testing.T) {
	pool := testdb.New(t)
	s := store.New(pool)
	ctx := context.Background()
	fenceProbe(t, pool)

	const lease = 300 * time.Millisecond
	epoch, ok, err := s.AcquireLeadership(ctx, leaderName, "a", lease)
	if err != nil || !ok {
		t.Fatalf("a acquire: %v, %v", ok, err)
	}
	a := store.Fence{Name: leaderName, Holder: "a", Epoch: epoch}

	inside := make(chan struct{})
	release := make(chan struct{})
	txDone := make(chan error, 1)
	go func() {
		txDone <- s.WithLeaderTx(ctx, a, func(tx pgx.Tx) error {
			close(inside)
			<-release
			return probeWrite(a)(tx)
		})
	}()
	<-inside
	time.Sleep(lease + 100*time.Millisecond) // the lease is now expired by the DB clock

	type result struct {
		epoch int64
		ok    bool
		err   error
	}
	takeover := make(chan result, 1)
	go func() {
		e, ok, err := s.AcquireLeadership(ctx, leaderName, "b", time.Minute)
		takeover <- result{e, ok, err}
	}()

	select {
	case r := <-takeover:
		t.Fatalf("takeover finished while A's fenced tx was open: %+v", r)
	case <-time.After(300 * time.Millisecond):
	}

	close(release)
	if err := <-txDone; err != nil {
		t.Fatalf("A's fenced tx: %v", err)
	}
	r := <-takeover
	if r.err != nil || !r.ok || r.epoch != epoch+1 {
		t.Fatalf("takeover after commit = %+v, want ok with epoch %d", r, epoch+1)
	}
	if got := probeEpochs(t, pool); len(got) != 1 || got[0] != epoch {
		t.Errorf("writes that landed: %v, want [%d]", got, epoch)
	}
}

// A stale leader's reaper writes nothing: the task stays RUNNING for the
// real leader to reap.
func TestReaperIsFenced(t *testing.T) {
	pool, s, _ := startRun(t, &dag.Workflow{Name: "wf", Tasks: []dag.TaskSpec{spec("a")}})
	ctx := context.Background()

	stale := leaderFence(t, s)
	fresh := leaderFence(t, s) // re-acquire: a new term, so stale is over

	c := claimAs(t, s, "w1", "a")
	expireLease(t, pool, c.ID)

	got, err := s.ReapExpiredLeases(ctx, stale, 10)
	if !errors.Is(err, store.ErrNotLeader) || len(got) != 0 {
		t.Fatalf("stale reap = %v, %v; want nothing and ErrNotLeader", got, err)
	}
	got, err = s.ReapExpiredLeases(ctx, fresh, 10)
	if err != nil || len(got) != 1 {
		t.Fatalf("leader reap = %v, %v; want 1 task", got, err)
	}
}
