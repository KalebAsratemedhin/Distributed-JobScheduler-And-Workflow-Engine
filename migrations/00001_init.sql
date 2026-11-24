-- Baseline migration. Verifies the goose toolchain end to end.
-- Core tables (workflow_definitions, workflow_runs, tasks, ...) arrive in
-- Phase 1, Step 1.3 as new migrations: `make migrate-new name=<name>`.

-- +goose Up
SELECT 1;

-- +goose Down
SELECT 1;
