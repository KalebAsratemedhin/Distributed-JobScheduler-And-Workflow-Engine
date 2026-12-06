//go:build integration

package store_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/store"
	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/testdb"
)

const leaderName = "scheduler"

func acquire(t *testing.T, s *store.Store, holder string) (int64, bool) {
	t.Helper()
	epoch, ok, err := s.AcquireLeadership(context.Background(), leaderName, holder, time.Minute)
	if err != nil {
		t.Fatalf("AcquireLeadership(%s): %v", holder, err)
	}
	return epoch, ok
}

// expireLeaderLease makes the lease look expired, as if its holder stopped
// renewing a while ago.
func expireLeaderLease(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	if _, err := pool.Exec(context.Background(),
		`UPDATE leader_lease SET expires_at = now() - interval '1 second' WHERE name = $1`, leaderName); err != nil {
		t.Fatal(err)
	}
}

func TestLeaderAcquireAndTakeover(t *testing.T) {
	pool := testdb.New(t)
	s := store.New(pool)
	ctx := context.Background()

	if _, err := s.GetLeaderLease(ctx, leaderName); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("GetLeaderLease before any acquire: %v, want ErrNotFound", err)
	}

	// First acquire creates the row with epoch 1.
	if epoch, ok := acquire(t, s, "a"); !ok || epoch != 1 {
		t.Fatalf("a acquire = %d, %v; want 1, true", epoch, ok)
	}
	// B can't take a valid lease.
	if _, ok := acquire(t, s, "b"); ok {
		t.Fatal("b acquired a lease a still holds")
	}
	l, err := s.GetLeaderLease(ctx, leaderName)
	if err != nil || l.HolderID != "a" || l.Epoch != 1 || !l.Valid {
		t.Fatalf("lease = %+v, %v; want a, epoch 1, valid", l, err)
	}

	// Renewal by the holder works.
	if err := s.RenewLeadership(ctx, leaderName, "a", 1, time.Minute); err != nil {
		t.Fatalf("a renew: %v", err)
	}

	// After expiry B takes over with a higher epoch, and A's renewal of
	// its old term is rejected.
	expireLeaderLease(t, pool)
	if epoch, ok := acquire(t, s, "b"); !ok || epoch != 2 {
		t.Fatalf("b takeover = %d, %v; want 2, true", epoch, ok)
	}
	if err := s.RenewLeadership(ctx, leaderName, "a", 1, time.Minute); !errors.Is(err, store.ErrLostOwnership) {
		t.Errorf("a renew after takeover: %v, want ErrLostOwnership", err)
	}
	if err := s.ResignLeadership(ctx, leaderName, "a", 1); !errors.Is(err, store.ErrLostOwnership) {
		t.Errorf("a resign after takeover: %v, want ErrLostOwnership", err)
	}
	// A renewal with the right holder but a stale epoch is rejected too.
	if err := s.RenewLeadership(ctx, leaderName, "b", 1, time.Minute); !errors.Is(err, store.ErrLostOwnership) {
		t.Errorf("b renew with stale epoch: %v, want ErrLostOwnership", err)
	}
}

// Re-acquiring your own lease starts a new term: the epoch still increases.
func TestLeaderReacquireBumpsEpoch(t *testing.T) {
	s := store.New(testdb.New(t))
	acquire(t, s, "a")
	if epoch, ok := acquire(t, s, "a"); !ok || epoch != 2 {
		t.Fatalf("a re-acquire = %d, %v; want 2, true", epoch, ok)
	}
	if err := s.RenewLeadership(context.Background(), leaderName, "a", 1, time.Minute); !errors.Is(err, store.ErrLostOwnership) {
		t.Errorf("renew of the abandoned term 1: %v, want ErrLostOwnership", err)
	}
}

func TestLeaderResignLetsStandbyTakeOver(t *testing.T) {
	s := store.New(testdb.New(t))
	ctx := context.Background()
	acquire(t, s, "a")
	if err := s.ResignLeadership(ctx, leaderName, "a", 1); err != nil {
		t.Fatalf("resign: %v", err)
	}
	if epoch, ok := acquire(t, s, "b"); !ok || epoch != 2 {
		t.Fatalf("b acquire after resign = %d, %v; want 2, true", epoch, ok)
	}
}

// Many nodes racing for the lease, both for the first insert and for a
// takeover after expiry: exactly one wins each round.
func TestLeaderConcurrentAcquireOneWinner(t *testing.T) {
	pool := testdb.New(t)
	s := store.New(pool)
	const nodes = 20

	race := func() (winners []string, epochs []int64) {
		var mu sync.Mutex
		var wg sync.WaitGroup
		start := make(chan struct{})
		for i := range nodes {
			wg.Go(func() {
				holder := fmt.Sprintf("node-%d", i)
				<-start
				epoch, ok, err := s.AcquireLeadership(context.Background(), leaderName, holder, time.Minute)
				if err != nil {
					t.Errorf("%s: %v", holder, err)
					return
				}
				if ok {
					mu.Lock()
					winners, epochs = append(winners, holder), append(epochs, epoch)
					mu.Unlock()
				}
			})
		}
		close(start)
		wg.Wait()
		return winners, epochs
	}

	for round := int64(1); round <= 3; round++ {
		winners, epochs := race()
		if len(winners) != 1 || epochs[0] != round {
			t.Fatalf("round %d: winners %v epochs %v; want one winner with epoch %d", round, winners, epochs, round)
		}
		expireLeaderLease(t, pool)
	}
}

// Every granted term is witnessed in leader_terms (the chaos checker's
// "one holder per epoch" reads it); a refused acquire records nothing.
func TestLeaderTermsRecordEveryGrant(t *testing.T) {
	pool := testdb.New(t)
	s := store.New(pool)

	acquire(t, s, "a")                   // epoch 1
	acquire(t, s, "a")                   // re-acquire: epoch 2, same holder
	if _, ok := acquire(t, s, "b"); ok { // refused: a's lease is valid
		t.Fatal("b acquired a valid lease")
	}
	expireLeaderLease(t, pool)
	acquire(t, s, "b") // epoch 3

	rows, err := pool.Query(context.Background(),
		`SELECT epoch || ':' || holder_id FROM leader_terms WHERE name = $1 ORDER BY epoch`, leaderName)
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for rows.Next() {
		var s string
		if err := rows.Scan(&s); err != nil {
			t.Fatal(err)
		}
		got = append(got, s)
	}
	if fmt.Sprint(got) != "[1:a 2:a 3:b]" {
		t.Errorf("leader_terms = %v, want [1:a 2:a 3:b]", got)
	}
}
