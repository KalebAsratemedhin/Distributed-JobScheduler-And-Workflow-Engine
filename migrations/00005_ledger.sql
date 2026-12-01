-- Demo side-effect target (Phase 4, Step 4.2). See design-plan §4.9.
--
-- The ledger stands in for a system *outside* the engine (a payments API, a
-- bank): the engine's own transactions never touch it. Only task handlers
-- write here, and they do it while running, before the engine records the
-- task's completion. So a worker that dies (or is paused past its lease)
-- after writing but before completing gets its task retried, and the retry
-- writes again. Whether that second write duplicates the entry depends only
-- on the handler:
--
--   ledger_write        passes the task's idempotency key (stable across
--                       attempts, D10); the UNIQUE constraint turns the
--                       retry's insert into a no-op.
--   ledger_write_unsafe passes no key (NULL); NULLs never conflict, so
--                       every attempt adds a row.

-- +goose Up
CREATE TABLE ledger (
    id              BIGINT      GENERATED ALWAYS AS IDENTITY,
    -- The dedupe key. NULL for unsafe writes: UNIQUE allows any number of
    -- NULLs, which is exactly the "no idempotency" behaviour we want to show.
    idempotency_key TEXT,
    -- Which task wrote the row ("<run_id>:<task name>"), always set and not
    -- unique, so duplicates from unsafe writes can be grouped and counted.
    task_key        TEXT        NOT NULL,
    -- The attempt that wrote it, to see which execution won.
    attempt         INT         NOT NULL,
    account         TEXT        NOT NULL,
    amount          BIGINT      NOT NULL, -- minor units (cents): money is never a float
    written_at      TIMESTAMPTZ NOT NULL DEFAULT now(),

    CONSTRAINT ledger_pkey            PRIMARY KEY (id),
    CONSTRAINT ledger_idempotency_key UNIQUE (idempotency_key),
    CONSTRAINT ledger_account_check   CHECK (account <> ''),
    CONSTRAINT ledger_attempt_check   CHECK (attempt >= 1)
);

CREATE INDEX ledger_task_key_idx ON ledger (task_key);

-- +goose Down
DROP TABLE ledger;
