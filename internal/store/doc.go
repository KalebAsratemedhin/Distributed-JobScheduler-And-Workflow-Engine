// Package store is the only package that talks to Postgres.
//
// SQL is hand-written with pgx (no ORM, no code generation): the queries are
// the core of the engine (SKIP LOCKED claims, conditional transitions,
// recursive CTEs) and each one should be readable and explainable as is.
//
// Building blocks:
//   - Open creates the connection pool.
//   - WithTx runs a function in a transaction: commit on nil, roll back on
//     error, panic or runtime.Goexit.
//   - DBTX is satisfied by both *pgxpool.Pool and pgx.Tx, so a query
//     function can run inside or outside a transaction.
//   - Sentinel errors (ErrNotFound, ErrConflict, ErrLostOwnership) are what
//     callers branch on. Raw pgx errors never leave this package as the
//     thing to check.
package store
