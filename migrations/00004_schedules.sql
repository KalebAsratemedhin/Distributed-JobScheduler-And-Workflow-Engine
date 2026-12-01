-- Cron schedules (Phase 3, Step 3.4). See design-plan §4.13.
--
-- The leader fires schedules inside fenced transactions. Two defences keep a
-- logical fire time from producing two runs:
--   1. fencing: a stale leader's transaction is rejected before it writes;
--   2. schedule_fires' primary key: even if two transactions both got past
--      fencing, only one row per (schedule, logical time) can exist.

-- +goose Up
CREATE TABLE schedules (
    id             UUID        NOT NULL DEFAULT gen_random_uuid(),
    name           TEXT        NOT NULL,
    -- Runs use the workflow's latest version at fire time, like
    -- POST /workflows/{name}/runs. There is no FK: definitions are keyed by
    -- (name, version), and the API checks the name exists on create.
    workflow_name  TEXT        NOT NULL,
    cron_expr      TEXT        NOT NULL,
    catch_up       TEXT        NOT NULL DEFAULT 'all',
    input          JSONB,
    enabled        BOOLEAN     NOT NULL DEFAULT true,

    -- Every logical fire time <= last_fired_for has been dealt with (fired,
    -- or skipped by the catch-up policy). Starts at creation time, so a new
    -- schedule never backfills the past.
    last_fired_for TIMESTAMPTZ NOT NULL,
    -- The first fire time after last_fired_for, kept so the leader can find
    -- due schedules with an index instead of evaluating every cron
    -- expression on every tick. NULL: the expression will never fire again.
    next_fire_at   TIMESTAMPTZ,

    created_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at     TIMESTAMPTZ NOT NULL DEFAULT now(),

    CONSTRAINT schedules_pkey           PRIMARY KEY (id),
    CONSTRAINT schedules_name           UNIQUE (name),
    CONSTRAINT schedules_name_check     CHECK (name <> ''),
    CONSTRAINT schedules_workflow_check CHECK (workflow_name <> ''),
    CONSTRAINT schedules_cron_check     CHECK (cron_expr <> ''),
    CONSTRAINT schedules_catch_up_check CHECK (catch_up IN ('all', 'latest', 'skip')),
    CONSTRAINT schedules_next_check     CHECK (next_fire_at > last_fired_for)
);

-- "Which enabled schedules are due?" Partial, so disabled schedules cost
-- nothing.
CREATE INDEX schedules_due_idx ON schedules (next_fire_at) WHERE enabled;

CREATE TABLE schedule_fires (
    schedule_id   UUID        NOT NULL,
    -- The logical fire time from the cron grid (09:00:00), never the moment
    -- the leader got to it. That is what makes it an identity two leaders
    -- would both compute, and so collide on.
    scheduled_for TIMESTAMPTZ NOT NULL,
    run_id        UUID        NOT NULL,
    -- The term that fired it. Lets a chaos test check that fires only come
    -- from leaders, and in epoch order.
    leader_epoch  BIGINT      NOT NULL,
    fired_at      TIMESTAMPTZ NOT NULL DEFAULT now(),

    CONSTRAINT schedule_fires_pkey PRIMARY KEY (schedule_id, scheduled_for),
    CONSTRAINT schedule_fires_schedule_fkey FOREIGN KEY (schedule_id)
        REFERENCES schedules (id) ON DELETE CASCADE,
    -- One fire, one run. RESTRICT: deleting the run would erase the record
    -- that this time already fired, inviting a re-fire.
    CONSTRAINT schedule_fires_run_fkey FOREIGN KEY (run_id)
        REFERENCES workflow_runs (id) ON DELETE RESTRICT,
    CONSTRAINT schedule_fires_run_id UNIQUE (run_id),
    CONSTRAINT schedule_fires_epoch_check CHECK (leader_epoch >= 1)
);

-- +goose Down
DROP TABLE schedule_fires;
DROP TABLE schedules;
