-- Leadership history (Phase 6, Step 6.3). See design-plan §4.18, invariant 4.
--
-- leader_lease only holds the *current* term. Leader-written rows
-- (schedule_fires.leader_epoch) record just an epoch, so to check "every
-- epoch had exactly one holder" after the fact we need to know who was
-- granted each epoch. AcquireLeadership appends a row here in the same
-- statement that grants the term.
--
-- Deliberately no UNIQUE (name, epoch): the chaos checker asks "did any
-- epoch get two holders?", and a constraint would turn that bug into an
-- acquire error instead of evidence. The lease row's own UPDATE already
-- serializes acquires; this table only witnesses it.

-- +goose Up
CREATE TABLE leader_terms (
    name        TEXT        NOT NULL,
    epoch       BIGINT      NOT NULL,
    holder_id   TEXT        NOT NULL,
    acquired_at TIMESTAMPTZ NOT NULL DEFAULT now(),

    CONSTRAINT leader_terms_epoch_check CHECK (epoch >= 1)
);

CREATE INDEX leader_terms_name_epoch_idx ON leader_terms (name, epoch);

-- +goose Down
DROP TABLE leader_terms;
