-- Leader election lease (Phase 3, Step 3.1). See design-plan §4.6/§4.7 and
-- my-design §5.
--
-- One row per elected role (today only 'scheduler'). The row is created by
-- the first acquire (INSERT ... ON CONFLICT), so there is no seed row and
-- tests can elect under any name.
--
-- epoch is the fencing token: it increases by one on every successful
-- acquire and never otherwise changes, so each leadership term has its own
-- epoch and a stale leader's epoch is always lower than the current one.
-- All times come from the database clock.

-- +goose Up
CREATE TABLE leader_lease (
    name        TEXT        NOT NULL,
    holder_id   TEXT        NOT NULL,
    epoch       BIGINT      NOT NULL,
    expires_at  TIMESTAMPTZ NOT NULL,
    acquired_at TIMESTAMPTZ NOT NULL DEFAULT now(),

    CONSTRAINT leader_lease_pkey        PRIMARY KEY (name),
    CONSTRAINT leader_lease_name_check  CHECK (name <> ''),
    CONSTRAINT leader_lease_holder_check CHECK (holder_id <> ''),
    CONSTRAINT leader_lease_epoch_check CHECK (epoch >= 1)
);

-- +goose Down
DROP TABLE leader_lease;
