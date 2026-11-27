package store

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// DBTX is what query functions accept. Both *pgxpool.Pool and pgx.Tx
// implement it, so the same function works standalone or as one step of a
// larger transaction.
type DBTX interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

var (
	_ DBTX = (*pgxpool.Pool)(nil)
	_ DBTX = (pgx.Tx)(nil)
)

// Open creates a connection pool and verifies the database is reachable.
//
// appName is reported to Postgres as application_name, so every connection
// in pg_stat_activity (and in lock-wait debugging) shows which node owns it.
// Pass the node ID.
//
// Pool sizing uses pgx's defaults (max(4, NumCPU) connections) unless the URL
// sets pool_max_conns; tune it once there is load to measure.
func Open(ctx context.Context, databaseURL, appName string) (*pgxpool.Pool, error) {
	cfg, err := pgxpool.ParseConfig(databaseURL)
	if err != nil {
		// Don't wrap with the URL: it contains the password.
		return nil, fmt.Errorf("parse database url: %w", err)
	}
	if appName != "" {
		cfg.ConnConfig.RuntimeParams["application_name"] = appName
	}

	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("create pool: %w", err)
	}
	// NewWithConfig connects lazily. Ping so a wrong URL or a down database
	// fails at startup, not on the first claim.
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("ping database: %w", err)
	}
	return pool, nil
}
