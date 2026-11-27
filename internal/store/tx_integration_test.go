//go:build integration

package store_test

import (
	"context"
	"errors"
	"runtime"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/store"
	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/testdb"
)

// insertDef inserts a workflow definition through q (a tx or the pool).
func insertDef(ctx context.Context, q store.DBTX, name string) error {
	_, err := q.Exec(ctx, `INSERT INTO workflow_definitions (name, version, dag) VALUES ($1, 1, '{}')`, name)
	return err
}

// countDefs counts definitions with the given name, outside any transaction.
func countDefs(t *testing.T, pool *pgxpool.Pool, name string) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(context.Background(),
		`SELECT count(*) FROM workflow_definitions WHERE name = $1`, name).Scan(&n); err != nil {
		t.Fatalf("count: %v", err)
	}
	return n
}

// assertNoLeakedConns checks every connection went back to the pool. A tx
// that is never committed or rolled back keeps its connection forever.
func assertNoLeakedConns(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	if n := pool.Stat().AcquiredConns(); n != 0 {
		t.Errorf("%d connections still acquired: a transaction leaked", n)
	}
}

func TestWithTxCommitsOnNil(t *testing.T) {
	pool := testdb.New(t)
	ctx := context.Background()

	err := store.WithTx(ctx, pool, func(tx pgx.Tx) error {
		return insertDef(ctx, tx, "committed")
	})
	if err != nil {
		t.Fatalf("WithTx: %v", err)
	}
	if n := countDefs(t, pool, "committed"); n != 1 {
		t.Errorf("rows after commit = %d, want 1", n)
	}
	assertNoLeakedConns(t, pool)
}

func TestWithTxRollsBackOnError(t *testing.T) {
	pool := testdb.New(t)
	ctx := context.Background()
	errBoom := errors.New("boom")

	err := store.WithTx(ctx, pool, func(tx pgx.Tx) error {
		if err := insertDef(ctx, tx, "rolled-back"); err != nil {
			return err
		}
		// Visible inside the transaction...
		var n int
		if err := tx.QueryRow(ctx, `SELECT count(*) FROM workflow_definitions WHERE name = 'rolled-back'`).Scan(&n); err != nil || n != 1 {
			t.Errorf("inside tx: n=%d err=%v, want 1 row", n, err)
		}
		return errBoom
	})
	if !errors.Is(err, errBoom) {
		t.Fatalf("WithTx returned %v, want fn's error", err)
	}
	// ...and gone after rollback.
	if n := countDefs(t, pool, "rolled-back"); n != 0 {
		t.Errorf("rows after rollback = %d, want 0", n)
	}
	assertNoLeakedConns(t, pool)
}

func TestWithTxRollsBackOnPanic(t *testing.T) {
	pool := testdb.New(t)
	ctx := context.Background()

	func() {
		defer func() {
			if r := recover(); r != "kaboom" {
				t.Errorf("recovered %v, want the original panic to propagate", r)
			}
		}()
		_ = store.WithTx(ctx, pool, func(tx pgx.Tx) error {
			if err := insertDef(ctx, tx, "panicked"); err != nil {
				t.Fatalf("insert: %v", err)
			}
			panic("kaboom")
		})
		t.Error("WithTx returned; the panic was swallowed")
	}()

	if n := countDefs(t, pool, "panicked"); n != 0 {
		t.Errorf("rows after panic = %d, want 0", n)
	}
	assertNoLeakedConns(t, pool)
}

// runtime.Goexit (what t.FailNow does) unwinds the goroutine without a
// panic, so recover() sees nothing. A rollback that relied on recover would
// leak the transaction here.
func TestWithTxRollsBackOnGoexit(t *testing.T) {
	pool := testdb.New(t)
	ctx := context.Background()

	var wg sync.WaitGroup
	wg.Go(func() {
		_ = store.WithTx(ctx, pool, func(tx pgx.Tx) error {
			if err := insertDef(ctx, tx, "goexit"); err != nil {
				t.Errorf("insert: %v", err)
			}
			runtime.Goexit()
			return nil
		})
	})
	wg.Wait()

	if n := countDefs(t, pool, "goexit"); n != 0 {
		t.Errorf("rows after Goexit = %d, want 0", n)
	}
	assertNoLeakedConns(t, pool)
}

// If fn ignores a failed statement and returns nil, Postgres has already
// aborted the transaction. Commit must fail and nothing must be committed,
// including writes made before the failure.
func TestWithTxSwallowedStatementErrorFailsCommit(t *testing.T) {
	pool := testdb.New(t)
	ctx := context.Background()

	err := store.WithTx(ctx, pool, func(tx pgx.Tx) error {
		if err := insertDef(ctx, tx, "before-failure"); err != nil {
			t.Fatalf("insert: %v", err)
		}
		_ = insertDef(ctx, tx, "before-failure") // duplicate (name, version): fails, error ignored
		return nil
	})
	if err == nil {
		t.Fatal("WithTx returned nil; commit of an aborted transaction must fail")
	}
	if n := countDefs(t, pool, "before-failure"); n != 0 {
		t.Errorf("rows = %d, want 0", n)
	}
	assertNoLeakedConns(t, pool)
}

// When the caller's context is canceled mid-transaction, WithTx must still
// roll back and release the connection (it rolls back with a context that
// outlives the canceled one).
func TestWithTxCanceledContext(t *testing.T) {
	pool := testdb.New(t)
	ctx, cancel := context.WithCancel(context.Background())

	err := store.WithTx(ctx, pool, func(tx pgx.Tx) error {
		if err := insertDef(ctx, tx, "canceled"); err != nil {
			t.Fatalf("insert: %v", err)
		}
		cancel()
		return ctx.Err()
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("WithTx returned %v, want context.Canceled", err)
	}
	if n := countDefs(t, pool, "canceled"); n != 0 {
		t.Errorf("rows = %d, want 0", n)
	}
	assertNoLeakedConns(t, pool)
}

func TestOpen(t *testing.T) {
	ctx := context.Background()
	if _, err := store.Open(ctx, "postgres://nobody@127.0.0.1:1/none?connect_timeout=1", "test"); err == nil {
		t.Error("Open with an unreachable server succeeded; it must ping")
	}
	if _, err := store.Open(ctx, "::not a url::", "test"); err == nil {
		t.Error("Open with a malformed URL succeeded")
	}

	// application_name is visible to Postgres. Use the per-test database URL.
	tdb := testdb.New(t)
	url := tdb.Config().ConnString()
	pool, err := store.Open(ctx, url, "node-42")
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer pool.Close()
	var app string
	if err := pool.QueryRow(ctx, `SELECT current_setting('application_name')`).Scan(&app); err != nil {
		t.Fatal(err)
	}
	if app != "node-42" {
		t.Errorf("application_name = %q, want node-42", app)
	}
}
