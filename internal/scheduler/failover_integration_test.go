//go:build integration

package scheduler

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/dag"
	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/store"
	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/testdb"
)

// Step 3.5: failover tests. A small in-process cluster of scheduler nodes
// against one database, with a chaos loop that
//
//   - restarts the leader (clean shutdown: it resigns), and
//   - partitions the leader from the lease: its acquire/renew/resign calls
//     fail, so its term runs out and a standby takes over. Its leader work
//     can still reach the database, and it notices the end of its term
//     late (zombieLag), which is what a GC pause or a stopped VM looks
//     like from the database's side. Those late writes must be fenced out.

var errPartitioned = errors.New("test: partitioned from the lease")

// partitionable wraps the store's lease calls with a switch that makes them
// fail.
type partitionable struct {
	*store.Store
	cut atomic.Bool
}

func (p *partitionable) AcquireLeadership(ctx context.Context, name, holder string, lease time.Duration) (int64, bool, error) {
	if p.cut.Load() {
		return 0, false, errPartitioned
	}
	return p.Store.AcquireLeadership(ctx, name, holder, lease)
}

func (p *partitionable) RenewLeadership(ctx context.Context, name, holder string, epoch int64, lease time.Duration) error {
	if p.cut.Load() {
		return errPartitioned
	}
	return p.Store.RenewLeadership(ctx, name, holder, epoch, lease)
}

func (p *partitionable) ResignLeadership(ctx context.Context, name, holder string, epoch int64) error {
	if p.cut.Load() {
		return errPartitioned
	}
	return p.Store.ResignLeadership(ctx, name, holder, epoch)
}

// zombieLag is how long after its term ends a node's leader work keeps
// going.
const zombieLag = 200 * time.Millisecond

// lateContext is cancelled lag after ctx is.
func lateContext(ctx context.Context, lag time.Duration) (context.Context, context.CancelFunc) {
	late, cancel := context.WithCancel(context.WithoutCancel(ctx))
	stop := context.AfterFunc(ctx, func() {
		t := time.NewTimer(lag)
		defer t.Stop()
		select {
		case <-t.C:
		case <-late.Done():
		}
		cancel()
	})
	return late, func() { stop(); cancel() }
}

type node struct {
	id     string
	lease  *partitionable
	e      *Elector
	cancel context.CancelFunc
	done   chan struct{}
}

type cluster struct {
	t     *testing.T
	s     *store.Store
	lease time.Duration
	// work is the leader work of node holder for one term. ctx is already
	// the late context.
	work func(ctx context.Context, holder string, epoch int64)

	mu    sync.Mutex
	nodes []*node
	gen   int
	terms atomic.Int64 // terms started, across all nodes
}

func newCluster(t *testing.T, s *store.Store, size int, lease time.Duration, work func(ctx context.Context, holder string, epoch int64)) *cluster {
	c := &cluster{t: t, s: s, lease: lease, work: work, nodes: make([]*node, size)}
	for i := range size {
		c.start(i)
	}
	t.Cleanup(c.stopAll)
	return c
}

// start starts node i with a fresh identity, as a restarted process would
// get.
func (c *cluster) start(i int) {
	c.mu.Lock()
	c.gen++
	n := &node{id: fmt.Sprintf("node%d-gen%d", i, c.gen), lease: &partitionable{Store: c.s}, done: make(chan struct{})}
	c.nodes[i] = n
	c.mu.Unlock()

	n.e = NewElector(n.lease, ElectorConfig{
		Name: SchedulerLease, NodeID: n.id, Lease: c.lease,
		RenewInterval: c.lease / 3, RetryInterval: 20 * time.Millisecond,
	}, func(ctx context.Context, epoch int64) {
		c.terms.Add(1)
		late, cancel := lateContext(ctx, zombieLag)
		defer cancel()
		c.work(late, n.id, epoch)
	}, slog.New(slog.DiscardHandler))

	ctx, cancel := context.WithCancel(context.Background())
	n.cancel = cancel
	go func() { defer close(n.done); _ = n.e.Run(ctx) }()
}

func (c *cluster) stop(i int) {
	c.mu.Lock()
	n := c.nodes[i]
	c.mu.Unlock()
	n.cancel()
	<-n.done
}

func (c *cluster) stopAll() {
	for i := range c.nodes {
		c.stop(i)
	}
}

// leader returns the node that believes it leads, or -1.
func (c *cluster) leader() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	for i, n := range c.nodes {
		if _, ok := n.e.Leader(); ok {
			return i
		}
	}
	return -1
}

// chaos disrupts the leader until ctx is done: a clean restart or a
// partition longer than the lease, alternating at random.
func (c *cluster) chaos(ctx context.Context, rng *rand.Rand) {
	for ctx.Err() == nil {
		if !sleep(ctx, time.Duration(200+rng.IntN(300))*time.Millisecond) {
			return
		}
		i := c.leader()
		if i < 0 {
			continue
		}
		if rng.IntN(2) == 0 {
			c.stop(i)
			c.start(i)
			continue
		}
		c.mu.Lock()
		n := c.nodes[i]
		c.mu.Unlock()
		n.lease.cut.Store(true)
		sleep(ctx, c.lease*2)
		n.lease.cut.Store(false)
	}
}

// At most one leader at any moment, by the measure that matters: whose
// writes land. Every node, while it believes it leads (and for zombieLag
// after), writes (epoch, holder) to a log as fast as it can, in fenced
// transactions. If two terms could ever write in overlapping time, the log
// would show an older epoch's write after a newer epoch's. It must not.
//
// Why not just sample Elector.Leader() on every node and check at most one
// says true? Because belief is not authority: a paused process believes
// whatever it believed when it was paused. The database's view of the
// fence is the only one that counts, and that is what this measures.
func TestAtMostOneLeaderUnderChurn(t *testing.T) {
	pool := testdb.New(t)
	s := store.New(pool)
	ctx := context.Background()
	if _, err := pool.Exec(ctx, `CREATE TABLE leader_log (id BIGSERIAL PRIMARY KEY, epoch BIGINT NOT NULL, holder TEXT NOT NULL)`); err != nil {
		t.Fatal(err)
	}

	var rejected atomic.Int64
	c := newCluster(t, s, 3, 300*time.Millisecond, func(ctx context.Context, holder string, epoch int64) {
		f := store.Fence{Name: SchedulerLease, Holder: holder, Epoch: epoch}
		for ctx.Err() == nil {
			err := s.WithLeaderTx(ctx, f, func(tx pgx.Tx) error {
				_, err := tx.Exec(ctx, `INSERT INTO leader_log (epoch, holder) VALUES ($1, $2)`, epoch, holder)
				return err
			})
			if errors.Is(err, store.ErrNotLeader) {
				rejected.Add(1)
			}
			sleep(ctx, 5*time.Millisecond)
		}
	})

	chaosCtx, stop := context.WithTimeout(ctx, 5*time.Second)
	defer stop()
	c.chaos(chaosCtx, rand.New(rand.NewPCG(1, 2)))
	c.stopAll()

	type entry struct {
		ID     int64
		Epoch  int64
		Holder string
	}
	rows, err := pool.Query(ctx, `SELECT id, epoch, holder FROM leader_log ORDER BY id`)
	if err != nil {
		t.Fatal(err)
	}
	log, err := pgx.CollectRows(rows, pgx.RowToStructByPos[entry])
	if err != nil {
		t.Fatal(err)
	}

	holders := map[int64]string{}
	var maxEpoch int64
	for _, e := range log {
		if e.Epoch < maxEpoch {
			t.Fatalf("write %d from epoch %d landed after epoch %d had written: two leaders overlapped", e.ID, e.Epoch, maxEpoch)
		}
		maxEpoch = e.Epoch
		if h, ok := holders[e.Epoch]; ok && h != e.Holder {
			t.Fatalf("epoch %d has two holders: %s and %s", e.Epoch, h, e.Holder)
		}
		holders[e.Epoch] = e.Holder
	}
	t.Logf("%d terms, %d epochs wrote, %d writes landed, %d zombie writes fenced out",
		c.terms.Load(), len(holders), len(log), rejected.Load())
	if len(holders) < 4 {
		t.Errorf("only %d epochs wrote: the chaos loop did not cause enough failovers to mean anything", len(holders))
	}
	if rejected.Load() == 0 {
		t.Error("no write was ever fenced out: the zombie scenario was not exercised")
	}
}

// The Phase 3 "done when": a schedule firing every second shows no
// duplicate and no missing schedule_fires rows across repeated leader
// restarts and partitions (with zombie leaders still trying to fire).
func TestCronFiresExactlyOnceAcrossFailovers(t *testing.T) {
	pool := testdb.New(t)
	s := store.New(pool)
	ctx := context.Background()

	wf := &dag.Workflow{Name: "tick", Tasks: []dag.TaskSpec{{Name: "a", Type: "echo", Timeout: dag.Duration(time.Second)}}}
	if _, err := s.CreateDefinition(ctx, wf); err != nil {
		t.Fatal(err)
	}
	sc, err := s.CreateSchedule(ctx, store.CreateScheduleParams{Name: "every-second", WorkflowName: "tick", Cron: "* * * * * *"})
	if err != nil {
		t.Fatal(err)
	}

	c := newCluster(t, s, 3, 400*time.Millisecond, func(ctx context.Context, holder string, epoch int64) {
		w := &LeaderWork{
			Name: SchedulerLease, Holder: holder,
			Firer: NewFirer(s, FirerConfig{Interval: 50 * time.Millisecond}, slog.New(slog.DiscardHandler)),
			Log:   slog.New(slog.DiscardHandler),
		}
		w.Run(ctx, epoch)
	})

	chaosCtx, stop := context.WithTimeout(ctx, 6*time.Second)
	defer stop()
	c.chaos(chaosCtx, rand.New(rand.NewPCG(3, 4)))

	// Let a stable leader catch up past the end of the chaos, then stop.
	var target time.Time
	if err := pool.QueryRow(ctx, `SELECT now()`).Scan(&target); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "cron to catch up", func() bool {
		var last time.Time
		_ = pool.QueryRow(ctx, `SELECT last_fired_for FROM schedules WHERE id = $1`, sc.ID).Scan(&last)
		return last.After(target)
	})
	c.stopAll()

	fires := loadFires(t, pool)
	if len(fires) < 5 {
		t.Fatalf("only %d fires", len(fires))
	}
	// First fire: the first whole second after the schedule was created.
	if want := sc.LastFiredFor.Truncate(time.Second).Add(time.Second); !fires[0].at.Equal(want) {
		t.Errorf("first fire %v, want %v (missed fires at the start)", fires[0].at, want)
	}
	epochs := map[int64]bool{}
	for i, f := range fires {
		epochs[f.epoch] = true
		if i == 0 {
			continue
		}
		if gap := f.at.Sub(fires[i-1].at); gap != time.Second {
			t.Errorf("fires %v and %v are %s apart: missing fires", fires[i-1].at, f.at, gap)
		}
		if f.epoch < fires[i-1].epoch {
			t.Errorf("fire %v by epoch %d came after epoch %d had fired: a stale leader fired", f.at, f.epoch, fires[i-1].epoch)
		}
	}
	// Every run belongs to exactly one fire: no run from a rolled-back or
	// duplicate fire survived.
	var runs int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM workflow_runs`).Scan(&runs); err != nil {
		t.Fatal(err)
	}
	if runs != len(fires) {
		t.Errorf("%d runs for %d fires", runs, len(fires))
	}
	t.Logf("%d fires over %d epochs (%d terms started)", len(fires), len(epochs), c.terms.Load())
	if len(epochs) < 3 {
		t.Errorf("fires came from only %d epochs: not enough failovers to mean anything", len(epochs))
	}
}

type fireRec struct {
	at    time.Time
	epoch int64
}

func loadFires(t *testing.T, pool *pgxpool.Pool) []fireRec {
	t.Helper()
	rows, err := pool.Query(context.Background(),
		`SELECT scheduled_for, leader_epoch FROM schedule_fires ORDER BY scheduled_for`)
	if err != nil {
		t.Fatal(err)
	}
	out, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (fireRec, error) {
		var f fireRec
		err := r.Scan(&f.at, &f.epoch)
		return f, err
	})
	if err != nil {
		t.Fatal(err)
	}
	return out
}
