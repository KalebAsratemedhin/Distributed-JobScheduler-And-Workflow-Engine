//go:build integration

// Package testdb gives each integration test its own freshly migrated
// Postgres database, so tests never see each other's rows or the dev data.
//
// It connects to the server in TEST_DATABASE_URL (falling back to
// DATABASE_URL, which `make test-integration` exports from .env), creates a
// database with a random name, applies the embedded migrations, and drops it
// when the test ends.
//
// Built only with the "integration" tag, so normal builds don't link it.
package testdb

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"net/url"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"

	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/migrations"
)

// New returns a pool connected to a new, fully migrated database that is
// dropped when t finishes. It fails the test (rather than skipping) when no
// database URL is set: running with -tags=integration means you asked for
// these tests.
func New(t testing.TB) *pgxpool.Pool {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	serverURL := os.Getenv("TEST_DATABASE_URL")
	if serverURL == "" {
		serverURL = os.Getenv("DATABASE_URL")
	}
	if serverURL == "" {
		t.Fatal("testdb: set TEST_DATABASE_URL or DATABASE_URL (make test-integration loads .env)")
	}

	// Admin connection to the server's existing database, used only to
	// create and drop the per-test database.
	admin, err := pgx.Connect(ctx, serverURL)
	if err != nil {
		t.Fatalf("testdb: connect: %v", err)
	}
	defer admin.Close(ctx)

	name := "test_" + randomHex(8)
	// Identifiers can't be bind parameters; Sanitize quotes it safely.
	ident := pgx.Identifier{name}.Sanitize()
	if _, err := admin.Exec(ctx, "CREATE DATABASE "+ident); err != nil {
		t.Fatalf("testdb: create database: %v", err)
	}

	pool, err := pgxpool.New(ctx, withDatabase(t, serverURL, name))
	if err != nil {
		t.Fatalf("testdb: connect to %s: %v", name, err)
	}

	// Registered before migrating so a failed migration still cleans up.
	// Cleanups run LIFO: close the pool, then drop the database.
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		conn, err := pgx.Connect(ctx, serverURL)
		if err != nil {
			t.Errorf("testdb: cleanup connect: %v", err)
			return
		}
		defer conn.Close(ctx)
		// FORCE terminates connections a test may have leaked.
		if _, err := conn.Exec(ctx, "DROP DATABASE IF EXISTS "+ident+" WITH (FORCE)"); err != nil {
			t.Errorf("testdb: drop %s: %v", name, err)
		}
	})
	t.Cleanup(pool.Close)

	sqlDB := stdlib.OpenDBFromPool(pool)
	defer sqlDB.Close()
	provider, err := goose.NewProvider(goose.DialectPostgres, sqlDB, migrations.FS)
	if err != nil {
		t.Fatalf("testdb: goose provider: %v", err)
	}
	if _, err := provider.Up(ctx); err != nil {
		t.Fatalf("testdb: migrate: %v", err)
	}
	return pool
}

// withDatabase returns rawURL with its database (the URL path) replaced.
func withDatabase(t testing.TB, rawURL, db string) string {
	t.Helper()
	u, err := url.Parse(rawURL)
	if err != nil {
		t.Fatalf("testdb: parse database url: %v", err) // the URL itself isn't printed: it has a password
	}
	u.Path = "/" + db
	return u.String()
}

func randomHex(n int) string {
	b := make([]byte, n)
	_, _ = rand.Read(b) // crypto/rand.Read never returns an error
	return hex.EncodeToString(b)
}
