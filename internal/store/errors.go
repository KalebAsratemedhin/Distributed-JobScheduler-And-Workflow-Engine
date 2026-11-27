package store

import (
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// Sentinel errors. Store functions wrap them with context
// (fmt.Errorf("...: %w", ErrNotFound)); callers check with errors.Is.
var (
	// ErrNotFound: the row being read or acted on doesn't exist.
	ErrNotFound = errors.New("not found")

	// ErrConflict: a unique constraint rejected the write (e.g. a duplicate
	// idempotency key, or a definition version that already exists).
	ErrConflict = errors.New("conflict")

	// ErrLostOwnership: a conditional transition matched 0 rows. The caller
	// no longer holds the row: its lease expired and the task was reclaimed
	// (a zombie), or another actor already moved it. This is expected under
	// failures and must be handled, never ignored (ground rule 4). A worker
	// that gets it must stop working on the task.
	ErrLostOwnership = errors.New("lost ownership")
)

// Postgres SQLSTATE codes we branch on.
// https://www.postgresql.org/docs/current/errcodes-appendix.html
const (
	codeUniqueViolation = "23505"
)

// requireOneRow turns the result of a conditional UPDATE into an error:
// exactly one row means we owned the row and moved it; zero rows means we
// lost the race or are a zombie. More than one is a bug in the WHERE clause
// (it should always pin a single row by id).
func requireOneRow(tag pgconn.CommandTag) error {
	switch n := tag.RowsAffected(); n {
	case 1:
		return nil
	case 0:
		return ErrLostOwnership
	default:
		return fmt.Errorf("store: conditional update affected %d rows, want 1", n)
	}
}

// translate maps driver errors to sentinels, keeping the original in the
// chain for logging:
//
//	pgx.ErrNoRows           -> ErrNotFound
//	unique violation 23505  -> ErrConflict (constraint name in the message)
//
// Anything else is returned unchanged.
func translate(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, pgx.ErrNoRows) {
		return fmt.Errorf("%w: %w", ErrNotFound, err)
	}
	if name, ok := uniqueViolation(err); ok {
		return fmt.Errorf("%w on %s: %w", ErrConflict, name, err)
	}
	return err
}

// uniqueViolation reports whether err is a unique-constraint violation and,
// if so, which constraint. The schema names every constraint, so callers can
// tell "duplicate idempotency key" (return the existing run) from other
// conflicts.
func uniqueViolation(err error) (constraint string, ok bool) {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == codeUniqueViolation {
		return pgErr.ConstraintName, true
	}
	return "", false
}
