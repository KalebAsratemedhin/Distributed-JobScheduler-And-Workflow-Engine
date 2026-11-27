package store

import (
	"errors"
	"fmt"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

func TestRequireOneRow(t *testing.T) {
	tests := []struct {
		tag     string
		wantErr error // nil, a sentinel, or errAny
	}{
		{"UPDATE 1", nil},
		{"UPDATE 0", ErrLostOwnership},
		{"UPDATE 2", errAny},
		{"DELETE 0", ErrLostOwnership},
	}
	for _, tt := range tests {
		t.Run(tt.tag, func(t *testing.T) {
			err := requireOneRow(pgconn.NewCommandTag(tt.tag))
			switch {
			case tt.wantErr == nil && err != nil:
				t.Fatalf("got %v, want nil", err)
			case tt.wantErr == errAny && (err == nil || errors.Is(err, ErrLostOwnership)):
				t.Fatalf("got %v, want a non-ownership error", err)
			case tt.wantErr != nil && tt.wantErr != errAny && !errors.Is(err, tt.wantErr):
				t.Fatalf("got %v, want %v", err, tt.wantErr)
			}
		})
	}
}

var errAny = errors.New("any error")

func TestTranslate(t *testing.T) {
	unique := &pgconn.PgError{Code: "23505", ConstraintName: "workflow_runs_idempotency_key"}
	check := &pgconn.PgError{Code: "23514", ConstraintName: "tasks_state_check"}
	plain := errors.New("boom")

	if translate(nil) != nil {
		t.Error("translate(nil) must be nil")
	}

	err := translate(fmt.Errorf("query: %w", pgx.ErrNoRows))
	if !errors.Is(err, ErrNotFound) || !errors.Is(err, pgx.ErrNoRows) {
		t.Errorf("ErrNoRows: got %v, want ErrNotFound wrapping ErrNoRows", err)
	}

	err = translate(fmt.Errorf("insert: %w", unique))
	if !errors.Is(err, ErrConflict) {
		t.Errorf("unique violation: got %v, want ErrConflict", err)
	}
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) || pgErr.ConstraintName != "workflow_runs_idempotency_key" {
		t.Errorf("unique violation: original PgError must stay in the chain, got %v", err)
	}

	if err := translate(check); err != check {
		t.Errorf("check violation: got %v, want it unchanged", err)
	}
	if err := translate(plain); err != plain {
		t.Errorf("plain error: got %v, want it unchanged", err)
	}
}

func TestUniqueViolation(t *testing.T) {
	name, ok := uniqueViolation(fmt.Errorf("x: %w", &pgconn.PgError{Code: "23505", ConstraintName: "c"}))
	if !ok || name != "c" {
		t.Errorf("got (%q, %v), want (\"c\", true)", name, ok)
	}
	if _, ok := uniqueViolation(&pgconn.PgError{Code: "23503"}); ok {
		t.Error("foreign key violation reported as unique violation")
	}
	if _, ok := uniqueViolation(errors.New("x")); ok {
		t.Error("plain error reported as unique violation")
	}
}
