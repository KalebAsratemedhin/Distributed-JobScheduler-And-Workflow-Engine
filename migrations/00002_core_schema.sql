-- Core schema for the single-node engine (Phase 1, Step 1.3).
--
-- Conventions:
--   * States are TEXT + CHECK, not Postgres enums: a CHECK can be dropped and
--     re-added in a migration; enum values can never be removed.
--   * Every constraint is named, so the store can map a violation
--     (pgconn.PgError.ConstraintName) to a meaningful error.
--   * IDs are UUIDs (gen_random_uuid() is built in since PG13).
--   * All timestamps are TIMESTAMPTZ and default to the DB clock (now()).
--   * Durations are INTERVAL so SQL can do `now() + timeout` directly.

-- +goose Up

-- ---------------------------------------------------------------------------
-- workflow_definitions: a versioned DAG. A run pins one version forever.
-- ---------------------------------------------------------------------------
CREATE TABLE workflow_definitions (
    id         UUID        NOT NULL DEFAULT gen_random_uuid(),
    name       TEXT        NOT NULL,
    version    INT         NOT NULL,
    dag        JSONB       NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),

    CONSTRAINT workflow_definitions_pkey         PRIMARY KEY (id),
    CONSTRAINT workflow_definitions_name_version UNIQUE (name, version),
    CONSTRAINT workflow_definitions_name_check   CHECK (name <> ''),
    CONSTRAINT workflow_definitions_version_check CHECK (version >= 1)
);

-- ---------------------------------------------------------------------------
-- workflow_runs: one execution of a definition.
-- ---------------------------------------------------------------------------
CREATE TABLE workflow_runs (
    id              UUID        NOT NULL DEFAULT gen_random_uuid(),
    definition_id   UUID        NOT NULL,
    state           TEXT        NOT NULL DEFAULT 'RUNNING',
    input           JSONB,
    -- Client-supplied dedupe key for run creation (T1). Nullable: NULLs are
    -- distinct, so clients that don't send a key never collide.
    idempotency_key TEXT,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at     TIMESTAMPTZ,

    CONSTRAINT workflow_runs_pkey            PRIMARY KEY (id),
    CONSTRAINT workflow_runs_idempotency_key UNIQUE (idempotency_key),
    -- RESTRICT: a definition with run history can't be deleted out from under it.
    CONSTRAINT workflow_runs_definition_fkey FOREIGN KEY (definition_id)
        REFERENCES workflow_definitions (id) ON DELETE RESTRICT,
    CONSTRAINT workflow_runs_state_check
        CHECK (state IN ('RUNNING', 'SUCCEEDED', 'FAILED')),
    -- Finished exactly when terminal. Re-drive (T10) must clear finished_at.
    CONSTRAINT workflow_runs_finished_check
        CHECK ((state = 'RUNNING') = (finished_at IS NULL))
);

-- Postgres does not index the referencing side of a FK. Without this, every
-- definition delete (RESTRICT check) and "runs of definition X" is a seq scan.
CREATE INDEX workflow_runs_definition_id_idx ON workflow_runs (definition_id);

-- ---------------------------------------------------------------------------
-- tasks: one DAG node within one run. This is the hot table.
-- ---------------------------------------------------------------------------
CREATE TABLE tasks (
    id                 UUID        NOT NULL DEFAULT gen_random_uuid(),
    run_id             UUID        NOT NULL,
    name               TEXT        NOT NULL,
    task_type          TEXT        NOT NULL,
    state              TEXT        NOT NULL,

    -- Number of parents that have not SUCCEEDED yet. Decremented by T4; the
    -- task becomes RUNNABLE when it reaches 0 (D1).
    pending_parents    INT         NOT NULL DEFAULT 0,

    input              JSONB,      -- static params from the task spec
    output             JSONB,      -- set on SUCCEEDED

    -- Retry policy, copied from the definition at run creation so a run is
    -- unaffected by later definition changes.
    -- attempt_count counts attempts that consume the budget; a graceful
    -- release (T9) doesn't. task_attempts.attempt_number counts every
    -- execution, so the two can differ.
    attempt_count      INT         NOT NULL DEFAULT 0,
    max_attempts       INT         NOT NULL DEFAULT 1,
    base_delay         INTERVAL    NOT NULL DEFAULT '0',
    max_delay          INTERVAL    NOT NULL DEFAULT '0',
    timeout            INTERVAL    NOT NULL,

    priority           INT         NOT NULL DEFAULT 0,
    run_after          TIMESTAMPTZ NOT NULL DEFAULT now(),

    -- Ownership (D4). current_attempt_id is regenerated on every claim and
    -- kept after the attempt ends (it shows which attempt produced the
    -- result). worker_id and lease_expires_at exist only while RUNNING.
    current_attempt_id UUID,
    worker_id          TEXT,
    lease_expires_at   TIMESTAMPTZ,
    started_at         TIMESTAMPTZ, -- start of the current attempt (T8 uses started_at + timeout)

    -- Stable across retries (D10). Generated so it can never drift from run_id/name.
    idempotency_key    TEXT        GENERATED ALWAYS AS (run_id::text || ':' || name) STORED,

    created_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at        TIMESTAMPTZ,

    CONSTRAINT tasks_pkey          PRIMARY KEY (id),
    CONSTRAINT tasks_run_id_name   UNIQUE (run_id, name),
    -- Target for the composite FKs in task_dependencies (same-run edges only).
    CONSTRAINT tasks_run_id_id     UNIQUE (run_id, id),
    CONSTRAINT tasks_run_fkey      FOREIGN KEY (run_id)
        REFERENCES workflow_runs (id) ON DELETE CASCADE,

    CONSTRAINT tasks_name_check      CHECK (name <> ''),
    CONSTRAINT tasks_task_type_check CHECK (task_type <> ''),
    CONSTRAINT tasks_state_check CHECK (state IN (
        'PENDING', 'RUNNABLE', 'RUNNING', 'RETRY_WAIT',
        'SUCCEEDED', 'FAILED', 'SKIPPED')),

    -- Retry policy sanity (mirrors dag.Validate; the DB is the last line).
    CONSTRAINT tasks_max_attempts_check  CHECK (max_attempts >= 1),
    CONSTRAINT tasks_attempt_count_check CHECK (attempt_count >= 0),
    CONSTRAINT tasks_delays_check
        CHECK (base_delay >= '0' AND max_delay >= base_delay),
    CONSTRAINT tasks_timeout_check       CHECK (timeout > '0'),

    -- Dependency bookkeeping:
    --   PENDING  => still waiting on at least one parent.
    --   anything that has run or can run => no parents outstanding.
    --   SKIPPED may keep a count: skipping must NOT touch pending_parents,
    --   so a re-drive (T10) can return it to PENDING with a correct count.
    CONSTRAINT tasks_pending_parents_check CHECK (pending_parents >= 0),
    CONSTRAINT tasks_pending_has_parents
        CHECK (state <> 'PENDING' OR pending_parents > 0),
    CONSTRAINT tasks_ready_has_no_parents
        CHECK (state IN ('PENDING', 'SKIPPED') OR pending_parents = 0),

    -- Ownership: RUNNING has a full lease; a lease exists only while RUNNING.
    -- This forces every transition out of RUNNING to clear the lease.
    CONSTRAINT tasks_running_has_lease CHECK (
        state <> 'RUNNING' OR (
            current_attempt_id IS NOT NULL AND worker_id IS NOT NULL AND
            lease_expires_at IS NOT NULL AND started_at IS NOT NULL AND
            attempt_count >= 1)),
    CONSTRAINT tasks_lease_only_while_running
        CHECK (state = 'RUNNING' OR (worker_id IS NULL AND lease_expires_at IS NULL)),

    -- Finished exactly when terminal. Re-drive (T10) must clear finished_at.
    CONSTRAINT tasks_finished_check CHECK (
        (state IN ('SUCCEEDED', 'FAILED', 'SKIPPED')) = (finished_at IS NOT NULL))
);

-- Claim (T2). The predicate must match the claim query's WHERE literally,
-- or the planner can't prove the query implies it and won't use the index.
-- RETRY_WAIT is included because the claim query picks it up directly (D2).
CREATE INDEX tasks_claim_idx ON tasks (priority DESC, run_after)
    WHERE state IN ('RUNNABLE', 'RETRY_WAIT');

-- Reaper (T7): "RUNNING with an expired lease". Partial, so it stays as small
-- as the set of in-flight tasks no matter how much history accumulates.
CREATE INDEX tasks_lease_expiry_idx ON tasks (lease_expires_at)
    WHERE state = 'RUNNING';

-- ---------------------------------------------------------------------------
-- task_dependencies: DAG edges, materialized per run. parent -> child means
-- "child depends on parent".
-- ---------------------------------------------------------------------------
CREATE TABLE task_dependencies (
    run_id         UUID NOT NULL,
    parent_task_id UUID NOT NULL,
    child_task_id  UUID NOT NULL,

    -- Leading column parent_task_id serves T4 (decrement children) and the
    -- recursive SKIP CTE (D7).
    CONSTRAINT task_dependencies_pkey PRIMARY KEY (parent_task_id, child_task_id),
    CONSTRAINT task_dependencies_no_self_edge CHECK (parent_task_id <> child_task_id),
    -- Composite FKs: both ends must be tasks of *this* run. A cross-run edge
    -- is unrepresentable.
    CONSTRAINT task_dependencies_parent_fkey FOREIGN KEY (run_id, parent_task_id)
        REFERENCES tasks (run_id, id) ON DELETE CASCADE,
    CONSTRAINT task_dependencies_child_fkey FOREIGN KEY (run_id, child_task_id)
        REFERENCES tasks (run_id, id) ON DELETE CASCADE
);

-- Lookups by child: a handler's parent outputs (Step 1.6), re-drive (T10),
-- and the ON DELETE CASCADE from the child side. Without it, deleting a run
-- does one seq scan of this table per deleted task.
CREATE INDEX task_dependencies_child_idx ON task_dependencies (child_task_id);

-- ---------------------------------------------------------------------------
-- task_attempts: one row per execution, for history and debugging.
-- ---------------------------------------------------------------------------
CREATE TABLE task_attempts (
    id             UUID        NOT NULL DEFAULT gen_random_uuid(),
    task_id        UUID        NOT NULL,
    attempt_number INT         NOT NULL,
    worker_id      TEXT        NOT NULL,
    state          TEXT        NOT NULL DEFAULT 'RUNNING',
    error_text     TEXT,
    started_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at    TIMESTAMPTZ,

    CONSTRAINT task_attempts_pkey           PRIMARY KEY (id),
    CONSTRAINT task_attempts_task_id_number UNIQUE (task_id, attempt_number),
    -- Target for tasks.current_attempt_id's composite FK below.
    CONSTRAINT task_attempts_task_id_id     UNIQUE (task_id, id),
    CONSTRAINT task_attempts_task_fkey      FOREIGN KEY (task_id)
        REFERENCES tasks (id) ON DELETE CASCADE,
    CONSTRAINT task_attempts_number_check   CHECK (attempt_number >= 1),
    CONSTRAINT task_attempts_state_check    CHECK (state IN (
        'RUNNING', 'SUCCEEDED', 'FAILED', 'LEASE_EXPIRED', 'RELEASED')),
    CONSTRAINT task_attempts_finished_check
        CHECK ((state = 'RUNNING') = (finished_at IS NULL))
);

-- At most one in-flight attempt per task. A double claim fails loudly here
-- instead of silently producing two owners.
CREATE UNIQUE INDEX task_attempts_one_running_idx ON task_attempts (task_id)
    WHERE state = 'RUNNING';

-- current_attempt_id must name a real attempt *of this task*. Added after
-- task_attempts exists (the reference is circular). Non-deferrable FKs are
-- checked at the end of the statement, so a single-statement claim
-- (UPDATE tasks ... RETURNING feeding INSERT INTO task_attempts via a CTE)
-- satisfies it, as does "insert attempt, then update task".
ALTER TABLE tasks ADD CONSTRAINT tasks_current_attempt_fkey
    FOREIGN KEY (id, current_attempt_id) REFERENCES task_attempts (task_id, id);

-- +goose Down
-- Reverse dependency order. Drop the circular FK first.
ALTER TABLE tasks DROP CONSTRAINT tasks_current_attempt_fkey;
DROP TABLE task_attempts;
DROP TABLE task_dependencies;
DROP TABLE tasks;
DROP TABLE workflow_runs;
DROP TABLE workflow_definitions;
