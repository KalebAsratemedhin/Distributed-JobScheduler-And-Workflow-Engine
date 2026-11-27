package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

// rollbackTimeout bounds a rollback issued after the caller's context is
// already done.
const rollbackTimeout = 5 * time.Second

// Beginner is what WithTx needs: *pgxpool.Pool implements it, and so does a
// pgx.Tx (where Begin creates a savepoint).
type Beginner interface {
	Begin(ctx context.Context) (pgx.Tx, error)
}

// WithTx runs fn inside a transaction on db.
//
//   - fn returns nil: commit. A commit error is returned.
//   - fn returns an error: roll back and return fn's error.
//   - fn panics or calls runtime.Goexit (e.g. t.FailNow in a test): roll
//     back, then let the panic or Goexit continue.
//
// fn must use the tx it is given, never the pool: a query on the pool runs
// on a different connection, outside this transaction.
//
// If fn swallows an error from a failed statement and returns nil, Postgres
// has already aborted the transaction, so commit fails and WithTx returns
// that error. Nothing is committed.
//
// A commit error is ambiguous: if the connection drops while COMMIT is in
// flight, the transaction may or may not have committed. Callers that retry
// must be idempotent (unique keys, conditional updates). This holds for
// every transition in the engine by design.
func WithTx(ctx context.Context, db Beginner, fn func(tx pgx.Tx) error) (err error) {
	tx, err := db.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin tx: %w", err)
	}

	// The deferred rollback covers every way out of fn that isn't a commit:
	// error return, panic and runtime.Goexit. No recover() is needed: a
	// deferred call runs during panic unwinding and the panic continues
	// afterwards on its own. Rollback after a successful commit is a no-op
	// (pgx returns ErrTxClosed, ignored here).
	committed := false
	defer func() {
		if committed {
			return
		}
		// Use a context that survives cancellation of ctx: if ctx was the
		// reason fn failed, rolling back with it would fail immediately.
		// (pgx would then close the connection, which also ends the
		// transaction, but an explicit rollback keeps the connection
		// reusable.)
		rbCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), rollbackTimeout)
		defer cancel()
		if rbErr := tx.Rollback(rbCtx); rbErr != nil && !errors.Is(rbErr, pgx.ErrTxClosed) && err != nil {
			err = errors.Join(err, fmt.Errorf("rollback tx: %w", rbErr))
		}
	}()

	if err := fn(tx); err != nil {
		return err
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit tx: %w", err)
	}
	committed = true
	return nil
}
