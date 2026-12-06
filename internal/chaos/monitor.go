package chaos

import (
	"context"
	"errors"
	"sort"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// DB is what the harness needs from Postgres (a *pgxpool.Pool). It only
// reads.
type DB interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
}

// LeaderLease is the leader lease name the scheduler elects under.
const LeaderLease = "scheduler"

// CurrentLeader returns the holder of a *valid* scheduler lease, or "".
func CurrentLeader(ctx context.Context, db DB) (string, error) {
	var holder string
	err := db.QueryRow(ctx, `
		SELECT holder_id FROM leader_lease
		WHERE name = $1 AND expires_at > now()`, LeaderLease).Scan(&holder)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", nil
	}
	return holder, err
}

// Monitor samples the leader lease while chaos runs and records every
// (epoch, holder) pair it sees. It is a second, independent witness for
// "one holder per epoch": leader_terms is written by the engine itself, the
// monitor only by watching.
type Monitor struct {
	DB       DB
	Interval time.Duration

	mu     sync.Mutex
	seen   map[int64]map[string]bool
	errors int
}

// Run samples until ctx ends.
func (m *Monitor) Run(ctx context.Context) {
	m.mu.Lock()
	m.seen = map[int64]map[string]bool{}
	m.mu.Unlock()
	t := time.NewTicker(m.Interval)
	defer t.Stop()
	for {
		var epoch int64
		var holder string
		err := m.DB.QueryRow(ctx, `SELECT epoch, holder_id FROM leader_lease WHERE name = $1`, LeaderLease).
			Scan(&epoch, &holder)
		m.mu.Lock()
		switch {
		case err == nil:
			if m.seen[epoch] == nil {
				m.seen[epoch] = map[string]bool{}
			}
			m.seen[epoch][holder] = true
		case !errors.Is(err, pgx.ErrNoRows) && ctx.Err() == nil:
			m.errors++
		}
		m.mu.Unlock()
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

// Observed returns the epochs seen, in order, and any epoch seen with
// more than one holder.
func (m *Monitor) Observed() (epochs []int64, conflicts map[int64][]string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	conflicts = map[int64][]string{}
	for e, holders := range m.seen {
		epochs = append(epochs, e)
		if len(holders) > 1 {
			for h := range holders {
				conflicts[e] = append(conflicts[e], h)
			}
			sort.Strings(conflicts[e])
		}
	}
	sort.Slice(epochs, func(i, j int) bool { return epochs[i] < epochs[j] })
	return epochs, conflicts
}
