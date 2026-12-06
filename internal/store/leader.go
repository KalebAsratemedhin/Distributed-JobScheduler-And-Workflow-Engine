package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

// Leader election on a lease row (design-plan §4.6, my-design §5). These
// are the raw transitions; scheduler.Elector drives them.

// AcquireLeadership tries to make holder the leader of name for lease,
// measured from the database's now().
//
// It succeeds when nobody holds the lease (first acquire inserts the row),
// the current lease has expired, or holder already holds it. Every success
// starts a new term and returns its epoch, one higher than the last, even
// when holder is re-acquiring its own lease: a process that stepped down
// (say, a renewal timed out although it committed) must not resume with
// the epoch its abandoned term used, or leftover work from that term would
// still pass the fencing check.
//
// ok is false when someone else holds a valid lease. Concurrent callers
// are serialized by the row lock (or, before the row exists, the primary
// key), so at most one of them wins.
//
// Every granted term is also appended to leader_terms in the same
// statement, so the chaos checker can verify one holder per epoch.
func (s *Store) AcquireLeadership(ctx context.Context, name, holder string, lease time.Duration) (epoch int64, ok bool, err error) {
	err = s.pool.QueryRow(ctx, `
		WITH granted AS (
			INSERT INTO leader_lease AS l (name, holder_id, epoch, expires_at, acquired_at)
			VALUES ($1, $2, 1, now() + $3::interval, now())
			ON CONFLICT (name) DO UPDATE
			SET holder_id   = EXCLUDED.holder_id,
			    epoch       = l.epoch + 1,
			    expires_at  = EXCLUDED.expires_at,
			    acquired_at = EXCLUDED.acquired_at
			WHERE l.expires_at <= now() OR l.holder_id = EXCLUDED.holder_id
			RETURNING name, epoch, holder_id, acquired_at
		)
		INSERT INTO leader_terms (name, epoch, holder_id, acquired_at)
		SELECT name, epoch, holder_id, acquired_at FROM granted
		RETURNING epoch`,
		name, holder, lease).Scan(&epoch)
	if errors.Is(err, pgx.ErrNoRows) {
		// The conflict's WHERE was false: a valid lease held by someone else.
		return 0, false, nil
	}
	if err != nil {
		return 0, false, fmt.Errorf("acquire leadership %q: %w", name, translate(err))
	}
	return epoch, true, nil
}

// RenewLeadership extends holder's lease of term epoch to now() + lease.
//
// ErrLostOwnership means the term is over: another node took over (the
// epoch moved on). The caller must stop acting as leader at once.
//
// There is no expires_at check: if the lease lapsed but nobody took over,
// holder+epoch still identify the only term there has been, so extending
// it is safe.
func (s *Store) RenewLeadership(ctx context.Context, name, holder string, epoch int64, lease time.Duration) error {
	tag, err := s.pool.Exec(ctx, `
		UPDATE leader_lease
		SET expires_at = now() + $4::interval
		WHERE name = $1 AND holder_id = $2 AND epoch = $3`,
		name, holder, epoch, lease)
	if err != nil {
		return fmt.Errorf("renew leadership %q epoch %d: %w", name, epoch, err)
	}
	if err := requireOneRow(tag); err != nil {
		return fmt.Errorf("renew leadership %q epoch %d: %w", name, epoch, err)
	}
	return nil
}

// ResignLeadership ends holder's term epoch by expiring the lease now, so
// a standby can take over on its next attempt instead of waiting out the
// lease. Used on graceful shutdown. ErrLostOwnership means the term had
// already ended.
func (s *Store) ResignLeadership(ctx context.Context, name, holder string, epoch int64) error {
	tag, err := s.pool.Exec(ctx, `
		UPDATE leader_lease
		SET expires_at = now()
		WHERE name = $1 AND holder_id = $2 AND epoch = $3`,
		name, holder, epoch)
	if err != nil {
		return fmt.Errorf("resign leadership %q epoch %d: %w", name, epoch, err)
	}
	if err := requireOneRow(tag); err != nil {
		return fmt.Errorf("resign leadership %q epoch %d: %w", name, epoch, err)
	}
	return nil
}

// LeaderLease is a leader_lease row.
type LeaderLease struct {
	Name       string
	HolderID   string
	Epoch      int64
	ExpiresAt  time.Time
	AcquiredAt time.Time
	// Valid: ExpiresAt is still in the future by the database clock.
	Valid bool
}

// GetLeaderLease reads the lease row for name. ErrNotFound if nobody has
// ever acquired it. For display and tests only: by the time the caller
// looks at it, it may be stale. Leader-only writes must use the fenced
// transaction, never this.
func (s *Store) GetLeaderLease(ctx context.Context, name string) (LeaderLease, error) {
	var l LeaderLease
	err := s.pool.QueryRow(ctx, `
		SELECT name, holder_id, epoch, expires_at, acquired_at, expires_at > now()
		FROM leader_lease WHERE name = $1`, name).
		Scan(&l.Name, &l.HolderID, &l.Epoch, &l.ExpiresAt, &l.AcquiredAt, &l.Valid)
	if err != nil {
		return LeaderLease{}, fmt.Errorf("get leader lease %q: %w", name, translate(err))
	}
	return l, nil
}
