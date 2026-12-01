package store

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
)

// ErrNotLeader: a fenced transaction found that its term is over. Either
// another node took over (the epoch moved on) or the lease ran out by the
// database clock. Nothing was written. The caller must stop leader work for
// this term; the elector will notice on its own and step down.
var ErrNotLeader = errors.New("not the leader")

// Fence identifies one leadership term: the leader_lease row, the holder,
// and the epoch it was granted (design-plan §4.7). It is the fencing token
// every leader-only write carries.
type Fence struct {
	Name   string
	Holder string
	Epoch  int64
}

func (f Fence) String() string {
	return fmt.Sprintf("%s/%s@%d", f.Name, f.Holder, f.Epoch)
}

// WithLeaderTx runs fn in a transaction that first proves term f is still
// current, by the database's own clock:
//
//	SELECT 1 FROM leader_lease
//	WHERE name = $1 AND holder_id = $2 AND epoch = $3 AND expires_at > now()
//	FOR SHARE
//
// 0 rows: ErrNotLeader, roll back, fn never runs.
//
// Why this is safe even for a leader that was paused (GC, SIGSTOP) past its
// lease and woke up still believing it leads:
//
//   - The check and fn's writes are in one transaction. FOR SHARE holds a
//     shared lock on the lease row until commit. A takeover is an UPDATE of
//     that row, which needs an exclusive lock, so it waits for us to commit.
//     There is no gap between "checked" and "wrote" for a new leader to slip
//     into.
//   - If the takeover committed first, the epoch no longer matches: 0 rows.
//   - If the lease lapsed but nobody took over yet, expires_at > now() is
//     false: 0 rows. We don't write on a lapsed lease even though nobody
//     else could be writing either, because the next acquire may be a
//     moment away, and a stale leader backing off is always correct.
//
// now() is the transaction's start time, so the check is "the lease was
// valid when this transaction began". That is enough: from then on the
// shared lock keeps anyone from taking the lease over until we commit.
//
// The consequence: holding the lock delays a takeover by at most the length
// of fn. Keep fenced transactions short (one schedule, one reaped task).
//
// Every leader-only write goes through this helper. No exceptions.
func (s *Store) WithLeaderTx(ctx context.Context, f Fence, fn func(tx pgx.Tx) error) error {
	return WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		if err := checkFence(ctx, tx, f); err != nil {
			return err
		}
		return fn(tx)
	})
}

// checkFence is the first statement of every fenced transaction.
func checkFence(ctx context.Context, tx pgx.Tx, f Fence) error {
	var one int
	err := tx.QueryRow(ctx, `
		SELECT 1 FROM leader_lease
		WHERE name = $1 AND holder_id = $2 AND epoch = $3 AND expires_at > now()
		FOR SHARE`,
		f.Name, f.Holder, f.Epoch).Scan(&one)
	if errors.Is(err, pgx.ErrNoRows) {
		return fmt.Errorf("fence %s: %w", f, ErrNotLeader)
	}
	if err != nil {
		return fmt.Errorf("fence %s: %w", f, err)
	}
	return nil
}
