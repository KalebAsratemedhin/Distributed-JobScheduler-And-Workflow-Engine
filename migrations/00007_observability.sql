-- Observability and dashboard support (Phase 5). Nothing here affects
-- correctness: these columns and tables only feed metrics and the dashboard.

-- +goose Up

-- ready_at: when the task last became claimable *because of a transition*
-- (run created, last parent succeeded, re-drive). The claim reports
-- now() - greatest(ready_at, run_after) as the task's queue wait:
-- run_after already covers retries (now() + backoff) and releases (now()),
-- but promotion leaves run_after at the run's creation time on purpose (see
-- store.Complete), so without ready_at a promoted child's queue wait would
-- include all the time its parents spent running.
ALTER TABLE tasks ADD COLUMN ready_at TIMESTAMPTZ NOT NULL DEFAULT now();

-- GET /runs lists newest first with keyset pagination on (created_at, id).
-- id breaks ties between runs created in the same transaction timestamp.
CREATE INDEX workflow_runs_created_idx ON workflow_runs (created_at DESC, id DESC);

-- nodes: presence of engine processes, for the dashboard's cluster view
-- (GET /cluster). Each worker and scheduler upserts its row every heartbeat
-- interval, idle or not, and marks it stopped on graceful shutdown. A
-- crashed process just stops updating last_seen_at.
--
-- Display only: nothing reads this to make a decision. Task ownership is
-- the lease on the task row, leadership is leader_lease.
CREATE TABLE nodes (
    id           TEXT        NOT NULL,
    kind         TEXT        NOT NULL,
    started_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_seen_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    stopped_at   TIMESTAMPTZ,
    -- Workers only: concurrency limit and tasks running at the last update.
    capacity     INT,
    in_flight    INT,

    CONSTRAINT nodes_pkey       PRIMARY KEY (id),
    CONSTRAINT nodes_kind_check CHECK (kind IN ('worker', 'scheduler'))
);

-- +goose Down
DROP TABLE nodes;
DROP INDEX workflow_runs_created_idx;
ALTER TABLE tasks DROP COLUMN ready_at;
