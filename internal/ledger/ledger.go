// Package ledger is the demo side-effect target for effectively-once
// execution (design-plan §4.9, implementation-plan Step 4.2).
//
// Treat it as an external system that happens to live in the same database:
// the engine never writes it in its own transactions, only task handlers do,
// while they run. That is what makes it a real test of idempotency: a write
// here is not rolled back when the engine later decides the attempt didn't
// count (lease lost, worker died), just like a charge on a payments API.
package ledger

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5/pgxpool"
)

// Entry is one ledger write.
type Entry struct {
	// IdempotencyKey dedupes the write. Empty means none: the row is always
	// inserted (stored as NULL, which never conflicts).
	IdempotencyKey string

	// TaskKey says which task wrote the row. Always set, never unique.
	TaskKey string

	// Attempt is the 1-based attempt that wrote it.
	Attempt int

	Account string
	Amount  int64 // minor units (cents)
}

// Ledger writes entries to the ledger table.
type Ledger struct {
	pool *pgxpool.Pool
}

// New returns a Ledger on pool.
func New(pool *pgxpool.Pool) *Ledger {
	return &Ledger{pool: pool}
}

// Append writes e and reports whether a row was inserted. With a key, a
// second Append of the same key inserts nothing and returns false: that is
// a success (the effect already happened), not an error.
//
// ON CONFLICT DO NOTHING is safe under concurrency: if two attempts insert
// the same key at once, the second waits for the first to commit and then
// sees the conflict. Exactly one row, whatever the timing.
func (l *Ledger) Append(ctx context.Context, e Entry) (inserted bool, err error) {
	if e.Account == "" {
		return false, errors.New("ledger: account is required")
	}
	var key any // "" -> NULL
	if e.IdempotencyKey != "" {
		key = e.IdempotencyKey
	}
	tag, err := l.pool.Exec(ctx, `
		INSERT INTO ledger (idempotency_key, task_key, attempt, account, amount)
		VALUES ($1, $2, $3, $4, $5)
		ON CONFLICT ON CONSTRAINT ledger_idempotency_key DO NOTHING`,
		key, e.TaskKey, e.Attempt, e.Account, e.Amount)
	if err != nil {
		return false, fmt.Errorf("ledger: append: %w", err)
	}
	return tag.RowsAffected() == 1, nil
}
