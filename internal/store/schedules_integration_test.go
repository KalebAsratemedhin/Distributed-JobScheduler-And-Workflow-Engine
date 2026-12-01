//go:build integration

package store_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/dag"
	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/schedule"
	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/store"
)

// newSchedule stores a one-task workflow and a schedule for it.
func newSchedule(t *testing.T, cron, catchUp string) (*pgxpool.Pool, *store.Store, store.Schedule) {
	t.Helper()
	pool, s, _ := setup(t, &dag.Workflow{Name: "wf", Tasks: []dag.TaskSpec{spec("a")}})
	sc, err := s.CreateSchedule(context.Background(), store.CreateScheduleParams{
		Name: "sched", WorkflowName: "wf", Cron: cron, CatchUp: catchUp, Input: []byte(`{"k":"v"}`),
	})
	if err != nil {
		t.Fatalf("CreateSchedule: %v", err)
	}
	return pool, s, sc
}

// rewind pretends the schedule was last dealt with d ago, as if the
// scheduler had been down since.
func rewind(t *testing.T, pool *pgxpool.Pool, id uuid.UUID, d time.Duration) {
	t.Helper()
	_, err := pool.Exec(context.Background(), `
		UPDATE schedules
		SET last_fired_for = date_trunc('minute', now()) - $2::interval,
		    next_fire_at   = date_trunc('minute', now()) - $2::interval + interval '1 minute'
		WHERE id = $1`, id, d)
	if err != nil {
		t.Fatal(err)
	}
}

type fireRow struct {
	ScheduledFor time.Time
	RunID        uuid.UUID
	Epoch        int64
}

func fires(t *testing.T, pool *pgxpool.Pool) []fireRow {
	t.Helper()
	rows, err := pool.Query(context.Background(),
		`SELECT scheduled_for, run_id, leader_epoch FROM schedule_fires ORDER BY scheduled_for`)
	if err != nil {
		t.Fatal(err)
	}
	got, err := pgx.CollectRows(rows, pgx.RowToStructByPos[fireRow])
	if err != nil {
		t.Fatal(err)
	}
	return got
}

func countRuns(t *testing.T, pool *pgxpool.Pool) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(context.Background(), `SELECT count(*) FROM workflow_runs`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func TestCreateScheduleStartsFromNow(t *testing.T) {
	_, s, sc := newSchedule(t, "* * * * *", "")
	if sc.CatchUp != schedule.CatchUpAll || !sc.Enabled {
		t.Errorf("schedule = %+v, want catch_up all, enabled", sc)
	}
	if time.Since(sc.LastFiredFor) > time.Minute || sc.NextFireAt == nil || !sc.NextFireAt.After(sc.LastFiredFor) {
		t.Errorf("last_fired_for %v, next %v: want now and the next minute", sc.LastFiredFor, sc.NextFireAt)
	}

	ctx := context.Background()
	if _, err := s.CreateSchedule(ctx, store.CreateScheduleParams{Name: "sched", WorkflowName: "wf", Cron: "@hourly"}); !errors.Is(err, store.ErrConflict) {
		t.Errorf("duplicate name: %v, want ErrConflict", err)
	}
	if _, err := s.CreateSchedule(ctx, store.CreateScheduleParams{Name: "x", WorkflowName: "nope", Cron: "@hourly"}); !errors.Is(err, store.ErrNotFound) {
		t.Errorf("unknown workflow: %v, want ErrNotFound", err)
	}
	if _, err := s.CreateSchedule(ctx, store.CreateScheduleParams{Name: "x", WorkflowName: "wf", Cron: "nope"}); !errors.Is(err, store.ErrInvalid) {
		t.Errorf("bad cron: %v, want ErrInvalid", err)
	}
}

func TestFireScheduleCatchUpAll(t *testing.T) {
	pool, s, sc := newSchedule(t, "* * * * *", "all")
	ctx := context.Background()
	rewind(t, pool, sc.ID, 3*time.Minute) // 3 missed minutes (the 4th, this minute, may not be due yet)

	due, err := s.DueSchedules(ctx, 10)
	if err != nil || len(due) != 1 || due[0] != sc.ID {
		t.Fatalf("DueSchedules = %v, %v", due, err)
	}

	f := leaderFence(t, s)
	res, err := s.FireSchedule(ctx, f, sc.ID, schedule.DefaultLimits)
	if err != nil {
		t.Fatalf("FireSchedule: %v", err)
	}
	if len(res.Fired) != 3 || res.Duplicates != 0 || res.More {
		t.Fatalf("result = %+v, want 3 fires", res)
	}

	got := fires(t, pool)
	if len(got) != 3 {
		t.Fatalf("schedule_fires has %d rows, want 3", len(got))
	}
	for i, r := range got {
		if r.Epoch != f.Epoch {
			t.Errorf("fire %d epoch = %d, want %d", i, r.Epoch, f.Epoch)
		}
		if i > 0 && r.ScheduledFor.Sub(got[i-1].ScheduledFor) != time.Minute {
			t.Errorf("fires %d and %d are not one minute apart: %v, %v", i-1, i, got[i-1].ScheduledFor, r.ScheduledFor)
		}
		// The run exists, has its task, and got the schedule's input.
		d, err := s.GetRun(ctx, r.RunID)
		if err != nil || len(d.Tasks) != 1 || string(d.Input) != `{"k": "v"}` {
			t.Errorf("run %s = %+v, %v", r.RunID, d, err)
		}
	}

	// Firing again right away finds nothing due: last_fired_for moved on.
	res, err = s.FireSchedule(ctx, f, sc.ID, schedule.DefaultLimits)
	if err != nil || len(res.Fired) != 0 {
		t.Errorf("second fire = %+v, %v; want nothing", res, err)
	}
	if due, _ := s.DueSchedules(ctx, 10); len(due) != 0 {
		t.Errorf("still due after firing: %v", due)
	}
}

func TestFireScheduleCatchUpLatest(t *testing.T) {
	pool, s, sc := newSchedule(t, "* * * * *", "latest")
	rewind(t, pool, sc.ID, 5*time.Minute)

	res, err := s.FireSchedule(context.Background(), leaderFence(t, s), sc.ID, schedule.DefaultLimits)
	if err != nil || len(res.Fired) != 1 || res.Skipped != 4 {
		t.Fatalf("result = %+v, %v; want 1 fired, 4 skipped", res, err)
	}
	if n := countRuns(t, pool); n != 1 {
		t.Errorf("%d runs, want 1", n)
	}
}

// Capped batches: More says "call again", and repeated calls drain the
// backlog without gaps or repeats.
func TestFireScheduleBatches(t *testing.T) {
	pool, s, sc := newSchedule(t, "* * * * *", "all")
	rewind(t, pool, sc.ID, 10*time.Minute)
	f := leaderFence(t, s)
	lim := schedule.Limits{MaxFires: 4, MaxScan: 1000}

	total := 0
	for i := 0; ; i++ {
		if i > 5 {
			t.Fatal("never drained")
		}
		res, err := s.FireSchedule(context.Background(), f, sc.ID, lim)
		if err != nil {
			t.Fatal(err)
		}
		total += len(res.Fired)
		if !res.More {
			break
		}
	}
	if total != 10 || len(fires(t, pool)) != 10 || countRuns(t, pool) != 10 {
		t.Errorf("fired %d, fires rows %d, runs %d; want 10 each", total, len(fires(t, pool)), countRuns(t, pool))
	}
}

// A stale leader fires nothing: no run, no fire row, last_fired_for
// untouched.
func TestFireScheduleIsFenced(t *testing.T) {
	pool, s, sc := newSchedule(t, "* * * * *", "all")
	rewind(t, pool, sc.ID, 3*time.Minute)
	stale := leaderFence(t, s)
	leaderFence(t, s) // a new term

	_, err := s.FireSchedule(context.Background(), stale, sc.ID, schedule.DefaultLimits)
	if !errors.Is(err, store.ErrNotLeader) {
		t.Fatalf("stale fire: %v, want ErrNotLeader", err)
	}
	if n := countRuns(t, pool); n != 0 {
		t.Errorf("stale leader created %d runs", n)
	}
	if due, _ := s.DueSchedules(context.Background(), 10); len(due) != 1 {
		t.Error("schedule is no longer due: the stale leader advanced it")
	}
}

// The second line of defence: if last_fired_for is moved back over times
// that already fired (a bug, a bad manual fix), the schedule_fires key
// refuses the repeats and their runs are rolled back.
func TestFireSchedulePrimaryKeyStopsDoubleFire(t *testing.T) {
	pool, s, sc := newSchedule(t, "* * * * *", "all")
	ctx := context.Background()
	f := leaderFence(t, s)
	rewind(t, pool, sc.ID, 3*time.Minute)
	if res, err := s.FireSchedule(ctx, f, sc.ID, schedule.DefaultLimits); err != nil || len(res.Fired) != 3 {
		t.Fatalf("first fire = %+v, %v", res, err)
	}

	rewind(t, pool, sc.ID, 3*time.Minute)
	res, err := s.FireSchedule(ctx, f, sc.ID, schedule.DefaultLimits)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Fired) != 0 || res.Duplicates != 3 {
		t.Errorf("refire = %+v, want 0 fired, 3 duplicates", res)
	}
	if n := countRuns(t, pool); n != 3 {
		t.Errorf("%d runs, want 3 (duplicate runs must be rolled back)", n)
	}
}

func TestDisabledScheduleDoesNotFireAndEnableRestartsFromNow(t *testing.T) {
	pool, s, sc := newSchedule(t, "* * * * *", "all")
	ctx := context.Background()
	f := leaderFence(t, s)

	if _, err := s.SetScheduleEnabled(ctx, "sched", false); err != nil {
		t.Fatal(err)
	}
	rewind(t, pool, sc.ID, 3*time.Minute) // "missed" while disabled
	if due, _ := s.DueSchedules(ctx, 10); len(due) != 0 {
		t.Errorf("disabled schedule is due: %v", due)
	}
	if res, err := s.FireSchedule(ctx, f, sc.ID, schedule.DefaultLimits); err != nil || len(res.Fired) != 0 {
		t.Errorf("fire disabled = %+v, %v; want nothing", res, err)
	}

	on, err := s.SetScheduleEnabled(ctx, "sched", true)
	if err != nil {
		t.Fatal(err)
	}
	if time.Since(on.LastFiredFor) > 5*time.Second {
		t.Errorf("enable kept last_fired_for %v; want now (no catch-up of disabled time)", on.LastFiredFor)
	}
	if res, _ := s.FireSchedule(ctx, f, sc.ID, schedule.DefaultLimits); len(res.Fired) != 0 {
		t.Errorf("fired %d right after enabling, want 0", len(res.Fired))
	}

	// Idempotent: enabling again changes nothing.
	again, err := s.SetScheduleEnabled(ctx, "sched", true)
	if err != nil || !again.LastFiredFor.Equal(on.LastFiredFor) {
		t.Errorf("second enable = %+v, %v; want unchanged", again, err)
	}
	if _, err := s.SetScheduleEnabled(ctx, "nope", true); !errors.Is(err, store.ErrNotFound) {
		t.Errorf("unknown schedule: %v, want ErrNotFound", err)
	}
}
