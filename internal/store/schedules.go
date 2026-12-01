package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/schedule"
)

// Schedule is a cron schedule that starts runs of a workflow.
type Schedule struct {
	ID           uuid.UUID
	Name         string
	WorkflowName string
	Cron         string
	CatchUp      schedule.CatchUp
	Input        json.RawMessage // nil when runs get no input
	Enabled      bool
	LastFiredFor time.Time
	NextFireAt   *time.Time // nil: will never fire again
	CreatedAt    time.Time
	UpdatedAt    time.Time
}

const scheduleColumns = `id, name, workflow_name, cron_expr, catch_up, input, enabled,
	last_fired_for, next_fire_at, created_at, updated_at`

func scanSchedule(row pgx.Row) (Schedule, error) {
	var sc Schedule
	err := row.Scan(&sc.ID, &sc.Name, &sc.WorkflowName, &sc.Cron, &sc.CatchUp, &sc.Input, &sc.Enabled,
		&sc.LastFiredFor, &sc.NextFireAt, &sc.CreatedAt, &sc.UpdatedAt)
	return sc, err
}

// CreateScheduleParams is the request to create a schedule.
type CreateScheduleParams struct {
	Name         string
	WorkflowName string
	Cron         string
	// CatchUp is "all", "latest" or "skip"; "" means "all".
	CatchUp string
	Input   json.RawMessage
	// Disabled creates the schedule switched off.
	Disabled bool
}

// CreateSchedule stores a new schedule. It starts from the present:
// last_fired_for is the database's now(), so the first fire is the first
// cron time after creation, never a backfill of the past.
//
// ErrInvalid: bad name, cron expression, policy or input. ErrNotFound: no
// workflow with that name. ErrConflict: the schedule name is taken.
//
// This is not leader work and is not fenced: it creates configuration, not
// fires. The leader reads it under a row lock when it fires.
func (s *Store) CreateSchedule(ctx context.Context, p CreateScheduleParams) (Schedule, error) {
	if p.Name == "" {
		return Schedule{}, fmt.Errorf("%w: schedule name is required", ErrInvalid)
	}
	if p.WorkflowName == "" {
		return Schedule{}, fmt.Errorf("%w: workflow is required", ErrInvalid)
	}
	c, err := schedule.Parse(p.Cron)
	if err != nil {
		return Schedule{}, fmt.Errorf("%w: %w", ErrInvalid, err)
	}
	policy, err := schedule.ParseCatchUp(p.CatchUp)
	if err != nil {
		return Schedule{}, fmt.Errorf("%w: %w", ErrInvalid, err)
	}
	if len(p.Input) > 0 && !json.Valid(p.Input) {
		return Schedule{}, fmt.Errorf("%w: schedule input is not valid JSON", ErrInvalid)
	}
	var input any
	if len(p.Input) > 0 {
		input = string(p.Input)
	}

	var sc Schedule
	err = WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		if _, err := latestDefinition(ctx, tx, p.WorkflowName); err != nil {
			return err
		}
		// The first fire time is computed in Go (the cron library), from
		// the database clock, so every time on a schedule comes from one
		// clock (D8).
		var now time.Time
		if err := tx.QueryRow(ctx, `SELECT now()`).Scan(&now); err != nil {
			return fmt.Errorf("read clock: %w", err)
		}
		sc, err = scanSchedule(tx.QueryRow(ctx, `
			INSERT INTO schedules (name, workflow_name, cron_expr, catch_up, input, enabled,
			                       last_fired_for, next_fire_at)
			VALUES ($1, $2, $3, $4, $5::jsonb, $6, $7, $8)
			RETURNING `+scheduleColumns,
			p.Name, p.WorkflowName, p.Cron, policy, input, !p.Disabled, now, nullTime(c.Next(now))))
		if err != nil {
			return fmt.Errorf("insert schedule: %w", translate(err))
		}
		return nil
	})
	if err != nil {
		return Schedule{}, err
	}
	return sc, nil
}

// ListSchedules returns every schedule, by name.
func (s *Store) ListSchedules(ctx context.Context) ([]Schedule, error) {
	rows, err := s.pool.Query(ctx, `SELECT `+scheduleColumns+` FROM schedules ORDER BY name`)
	if err != nil {
		return nil, fmt.Errorf("list schedules: %w", err)
	}
	list, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (Schedule, error) {
		return scanSchedule(row)
	})
	if err != nil {
		return nil, fmt.Errorf("list schedules: %w", err)
	}
	return list, nil
}

// SetScheduleEnabled switches a schedule on or off. ErrNotFound if there is
// no schedule with that name.
//
// Enabling a disabled schedule restarts it from the present
// (last_fired_for = now()): the time it spent disabled is not caught up.
// Whoever disabled it didn't want those runs; the catch-up policy is for
// fires lost to outages, not for fires someone switched off. Enabling an
// enabled schedule (or disabling a disabled one) changes nothing, so the
// call is idempotent.
func (s *Store) SetScheduleEnabled(ctx context.Context, name string, enabled bool) (Schedule, error) {
	var sc Schedule
	err := WithTx(ctx, s.pool, func(tx pgx.Tx) error {
		// FOR UPDATE: the leader fires under the same row lock, so it
		// either fires before we switch the schedule off, or sees it off.
		cur, err := scanSchedule(tx.QueryRow(ctx,
			`SELECT `+scheduleColumns+` FROM schedules WHERE name = $1 FOR UPDATE`, name))
		if err != nil {
			return fmt.Errorf("schedule %q: %w", name, translate(err))
		}
		if cur.Enabled == enabled {
			sc = cur
			return nil
		}

		last, next := cur.LastFiredFor, cur.NextFireAt
		if enabled {
			c, err := schedule.Parse(cur.Cron)
			if err != nil {
				return fmt.Errorf("schedule %q has a bad cron expression: %w", name, err)
			}
			if err := tx.QueryRow(ctx, `SELECT now()`).Scan(&last); err != nil {
				return fmt.Errorf("read clock: %w", err)
			}
			next = nullTime(c.Next(last))
		}
		sc, err = scanSchedule(tx.QueryRow(ctx, `
			UPDATE schedules
			SET enabled = $2, last_fired_for = $3, next_fire_at = $4, updated_at = now()
			WHERE id = $1
			RETURNING `+scheduleColumns,
			cur.ID, enabled, last, next))
		if err != nil {
			return fmt.Errorf("update schedule %q: %w", name, err)
		}
		return nil
	})
	if err != nil {
		return Schedule{}, err
	}
	return sc, nil
}

// DueSchedules returns up to limit enabled schedules whose next fire time
// has passed, most overdue first. It is only a hint for the leader loop:
// FireSchedule re-reads each schedule under its row lock.
func (s *Store) DueSchedules(ctx context.Context, limit int) ([]uuid.UUID, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT id FROM schedules
		WHERE enabled AND next_fire_at <= now()
		ORDER BY next_fire_at
		LIMIT $1`, limit)
	if err != nil {
		return nil, fmt.Errorf("due schedules: %w", err)
	}
	ids, err := pgx.CollectRows(rows, pgx.RowTo[uuid.UUID])
	if err != nil {
		return nil, fmt.Errorf("due schedules: %w", err)
	}
	return ids, nil
}

// Fire is one logical fire time that started a run.
type Fire struct {
	ScheduledFor time.Time
	RunID        uuid.UUID
}

// FireResult is what one FireSchedule call did.
type FireResult struct {
	ScheduleID uuid.UUID
	Name       string
	Fired      []Fire
	// Skipped counts due times dropped by the catch-up policy.
	Skipped int
	// Duplicates counts fire times that already had a schedule_fires row.
	// It should always be 0: last_fired_for moves past every time that
	// fires, in the same transaction. A nonzero count means the primary key
	// (the second line of defence) caught something the first didn't.
	Duplicates int
	// More: a cap was hit and more fire times are already due. The caller
	// should call again without waiting for the next tick.
	More bool
}

// errAlreadyFired rolls back one fire's savepoint.
var errAlreadyFired = errors.New("already fired")

// FireSchedule fires the due times of one schedule, in one transaction
// fenced by f:
//
//  1. lock the schedule row and re-read it (it may have been disabled or
//     already fired since DueSchedules looked);
//  2. compute the fire times from last_fired_for and the database's now()
//     (schedule.Due, with the schedule's catch-up policy and lim);
//  3. for each: create the run, then INSERT INTO schedule_fires ... ON
//     CONFLICT DO NOTHING. If the row already existed, roll back to a
//     savepoint, undoing that run;
//  4. advance last_fired_for and next_fire_at.
//
// All or nothing: a crash or a lost term at any point leaves no run without
// its fire row and no fire row without last_fired_for moved past it.
//
// ErrNotLeader: the term is over, nothing was written. ErrNotFound: the
// schedule was deleted, or its workflow has no definition.
func (s *Store) FireSchedule(ctx context.Context, f Fence, id uuid.UUID, lim schedule.Limits) (FireResult, error) {
	res := FireResult{ScheduleID: id}
	err := s.WithLeaderTx(ctx, f, func(tx pgx.Tx) error {
		var now time.Time
		sc, err := scanSchedule(tx.QueryRow(ctx,
			`SELECT `+scheduleColumns+` FROM schedules WHERE id = $1 FOR UPDATE`, id))
		if err != nil {
			return fmt.Errorf("schedule %s: %w", id, translate(err))
		}
		res.Name = sc.Name
		if !sc.Enabled {
			return nil
		}
		if err := tx.QueryRow(ctx, `SELECT now()`).Scan(&now); err != nil {
			return fmt.Errorf("read clock: %w", err)
		}
		c, err := schedule.Parse(sc.Cron)
		if err != nil {
			return fmt.Errorf("schedule %q has a bad cron expression: %w", sc.Name, err)
		}
		policy, err := schedule.ParseCatchUp(string(sc.CatchUp))
		if err != nil {
			return fmt.Errorf("schedule %q: %w", sc.Name, err)
		}

		plan := schedule.Due(c, sc.LastFiredFor, now, policy, lim)
		res.Skipped = plan.Skipped
		res.More = !plan.Next.IsZero() && !plan.Next.After(now)

		if len(plan.Fire) > 0 {
			def, err := latestDefinition(ctx, tx, sc.WorkflowName)
			if err != nil {
				return fmt.Errorf("schedule %q: %w", sc.Name, err)
			}
			for _, at := range plan.Fire {
				runID, err := fireOnce(ctx, tx, f, sc, def, at)
				if errors.Is(err, errAlreadyFired) {
					res.Duplicates++
					continue
				}
				if err != nil {
					return fmt.Errorf("schedule %q fire %s: %w", sc.Name, at.Format(time.RFC3339), err)
				}
				res.Fired = append(res.Fired, Fire{ScheduledFor: at, RunID: runID})
			}
		}

		_, err = tx.Exec(ctx, `
			UPDATE schedules SET last_fired_for = $2, next_fire_at = $3, updated_at = now()
			WHERE id = $1`,
			id, plan.LastFiredFor, nullTime(plan.Next))
		if err != nil {
			return fmt.Errorf("advance schedule %q: %w", sc.Name, err)
		}
		return nil
	})
	if err != nil {
		return FireResult{ScheduleID: id}, err
	}
	return res, nil
}

// fireOnce creates the run for one logical fire time and records the fire,
// inside a savepoint (WithTx on a pgx.Tx), so a duplicate undoes only its
// own run.
func fireOnce(ctx context.Context, tx pgx.Tx, f Fence, sc Schedule, def Definition, at time.Time) (runID uuid.UUID, err error) {
	err = WithTx(ctx, tx, func(sp pgx.Tx) error {
		var input any
		if len(sc.Input) > 0 {
			input = string(sc.Input)
		}
		if err := sp.QueryRow(ctx, `
			INSERT INTO workflow_runs (definition_id, input) VALUES ($1, $2::jsonb)
			RETURNING id`, def.ID, input).Scan(&runID); err != nil {
			return fmt.Errorf("insert run: %w", translate(err))
		}
		if err := insertTasks(ctx, sp, runID, &def.Workflow); err != nil {
			return err
		}
		tag, err := sp.Exec(ctx, `
			INSERT INTO schedule_fires (schedule_id, scheduled_for, run_id, leader_epoch)
			VALUES ($1, $2, $3, $4)
			ON CONFLICT ON CONSTRAINT schedule_fires_pkey DO NOTHING`,
			sc.ID, at, runID, f.Epoch)
		if err != nil {
			return fmt.Errorf("record fire: %w", translate(err))
		}
		if tag.RowsAffected() == 0 {
			return errAlreadyFired
		}
		// In the savepoint, so a duplicate fire rolls back its event too.
		return emit(ctx, sp, EventRunStarted, runStartedEvent{
			RunID: runID, DefinitionID: def.ID, Workflow: def.Name,
			Schedule: sc.Name, ScheduledFor: &at,
		})
	})
	return runID, err
}

// nullTime maps the zero time to SQL NULL.
func nullTime(t time.Time) *time.Time {
	if t.IsZero() {
		return nil
	}
	return &t
}
