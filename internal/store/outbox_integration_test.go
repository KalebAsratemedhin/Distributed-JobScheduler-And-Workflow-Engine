//go:build integration

package store_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/dag"
	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/schedule"
	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/store"
)

type outboxRow struct {
	Type    string
	Payload map[string]any
}

// events returns the outbox as "type" plus the decoded payload, ordered by
// created_at. Events of one transaction share a created_at (it's the
// transaction's start time), so within one the order is arbitrary.
func events(t *testing.T, pool *pgxpool.Pool) []outboxRow {
	t.Helper()
	rows, err := pool.Query(context.Background(), `SELECT event_type, payload FROM outbox ORDER BY created_at, event_type`)
	if err != nil {
		t.Fatal(err)
	}
	var out []outboxRow
	for rows.Next() {
		var r outboxRow
		var raw []byte
		if err := rows.Scan(&r.Type, &raw); err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(raw, &r.Payload); err != nil {
			t.Fatal(err)
		}
		out = append(out, r)
	}
	return out
}

// eventKeys summarizes events as sorted "type task/state" strings: the test
// checks which events exist, not their order (see events).
func eventKeys(evs []outboxRow) []string {
	var out []string
	for _, e := range evs {
		k := e.Type
		if v, ok := e.Payload["task"]; ok {
			k += " " + v.(string)
		}
		if v, ok := e.Payload["state"]; ok {
			k += " " + v.(string)
		}
		out = append(out, k)
	}
	slices.Sort(out)
	return out
}

// find returns the one event of type typ.
func find(t *testing.T, evs []outboxRow, typ string) map[string]any {
	t.Helper()
	var found []map[string]any
	for _, e := range evs {
		if e.Type == typ {
			found = append(found, e.Payload)
		}
	}
	if len(found) != 1 {
		t.Fatalf("%d %s events, want 1", len(found), typ)
	}
	return found[0]
}

// A run's whole life, success path: one event per key transition, written
// by the transition itself. An idempotent replay of the create adds none.
func TestOutboxEventsForSuccessfulRun(t *testing.T) {
	pool, s, def := setup(t, &dag.Workflow{Name: "wf", Tasks: []dag.TaskSpec{spec("a"), spec("b", "a")}})
	ctx := context.Background()
	run, _, err := s.CreateRun(ctx, store.CreateRunParams{DefinitionID: def.ID, IdempotencyKey: "k"})
	if err != nil {
		t.Fatal(err)
	}
	if _, created, err := s.CreateRun(ctx, store.CreateRunParams{DefinitionID: def.ID, IdempotencyKey: "k"}); err != nil || created {
		t.Fatalf("replay: created=%v err=%v", created, err)
	}

	a := claimNamed(t, s, "a")["a"]
	mustComplete(t, s, a, "")
	b := claimNamed(t, s, "b")["b"]
	mustComplete(t, s, b, "")

	got := events(t, pool)
	want := []string{"run.finished SUCCEEDED", "run.started", "task.succeeded a", "task.succeeded b"}
	if fmt.Sprint(eventKeys(got)) != fmt.Sprint(want) {
		t.Fatalf("events = %v, want %v", eventKeys(got), want)
	}
	if p := find(t, got, store.EventRunStarted); p["run_id"] != run.ID.String() || p["workflow"] != "wf" {
		t.Errorf("run.started payload = %v", p)
	}
	for _, e := range got {
		if e.Type == store.EventTaskSucceeded && e.Payload["task"] == "a" {
			if p := e.Payload; p["task_id"] != a.ID.String() || p["attempt"] != float64(1) || p["run_id"] != run.ID.String() {
				t.Errorf("task.succeeded payload = %v", p)
			}
		}
	}
}

// Failure path: a retryable failure is not an event (the task isn't done);
// the final failure is, and so is the run finishing FAILED. Skipped
// descendants are reported through run.finished, not one by one.
func TestOutboxEventsForFailedRun(t *testing.T) {
	wf := &dag.Workflow{Name: "wf", Tasks: []dag.TaskSpec{spec("a"), spec("b", "a")}}
	wf.Tasks[0].Retry = noBackoff(2)
	pool, s, _ := startRun(t, wf)
	ctx := context.Background()

	a := claimNamed(t, s, "a")["a"]
	if o, err := s.Fail(ctx, a.ID, a.AttemptID, "boom 1", false); err != nil || o.State != store.TaskRetryWait {
		t.Fatalf("first fail = %+v, %v", o, err)
	}
	if got := eventKeys(events(t, pool)); len(got) != 1 {
		t.Errorf("events after a retryable failure = %v, want only run.started", got)
	}

	a = claimNamed(t, s, "a")["a"]
	if _, err := s.Fail(ctx, a.ID, a.AttemptID, "boom 2", false); err != nil {
		t.Fatal(err)
	}
	got := events(t, pool)
	want := []string{"run.finished FAILED", "run.started", "task.failed a"}
	if fmt.Sprint(eventKeys(got)) != fmt.Sprint(want) {
		t.Fatalf("events = %v, want %v", eventKeys(got), want)
	}
	if p := find(t, got, store.EventTaskFailed); p["error"] != "boom 2" || p["attempt"] != float64(2) {
		t.Errorf("task.failed payload = %v", p)
	}
}

// A zombie's report is rejected, and so is its event: the event exists
// only because the transition committed.
func TestOutboxNoEventFromZombie(t *testing.T) {
	pool, s, _ := startRun(t, &dag.Workflow{Name: "wf", Tasks: []dag.TaskSpec{spec("a")}})
	ctx := context.Background()
	zombie := claimAs(t, s, "zombie", "a")
	expireLease(t, pool, zombie.ID)
	if len(reapExpired(t, s)) != 1 {
		t.Fatal("reap failed")
	}

	before := len(events(t, pool))
	if _, err := s.Complete(ctx, zombie.ID, zombie.AttemptID, nil); !errors.Is(err, store.ErrLostOwnership) {
		t.Fatalf("zombie Complete = %v", err)
	}
	if _, err := s.Fail(ctx, zombie.ID, zombie.AttemptID, "x", true); !errors.Is(err, store.ErrLostOwnership) {
		t.Fatalf("zombie Fail = %v", err)
	}
	if after := len(events(t, pool)); after != before {
		t.Errorf("zombie added %d events", after-before)
	}
}

// The reaper's final failure (fenced, in the leader's transaction) emits
// task.failed like a worker's would.
func TestOutboxReaperFailureEmits(t *testing.T) {
	pool, s, _ := startRun(t, &dag.Workflow{Name: "wf", Tasks: []dag.TaskSpec{spec("a")}})
	c := claimAs(t, s, "w1", "a")
	expireLease(t, pool, c.ID)
	reapExpired(t, s)

	got := eventKeys(events(t, pool))
	want := []string{"run.finished FAILED", "run.started", "task.failed a"}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Errorf("events = %v, want %v", got, want)
	}
}

// Scheduled runs announce themselves too, with the logical fire time, and a
// duplicate fire's event is rolled back with its run.
func TestOutboxScheduledRunEvents(t *testing.T) {
	pool, s, sc := newSchedule(t, "* * * * *", "all")
	ctx := context.Background()
	f := leaderFence(t, s)
	rewind(t, pool, sc.ID, 2*time.Minute)
	if res, err := s.FireSchedule(ctx, f, sc.ID, schedule.DefaultLimits); err != nil || len(res.Fired) != 2 {
		t.Fatalf("fire = %+v, %v", res, err)
	}
	rewind(t, pool, sc.ID, 2*time.Minute)
	if res, err := s.FireSchedule(ctx, f, sc.ID, schedule.DefaultLimits); err != nil || res.Duplicates != 2 {
		t.Fatalf("refire = %+v, %v", res, err)
	}

	got := events(t, pool)
	if len(got) != 2 {
		t.Fatalf("events = %v, want 2 run.started (duplicates rolled back)", eventKeys(got))
	}
	for _, e := range got {
		if e.Type != store.EventRunStarted || e.Payload["schedule"] != "sched" || e.Payload["scheduled_for"] == nil {
			t.Errorf("event = %+v", e)
		}
	}
}

// --- DeliverOutbox ---

func noWait(int) time.Duration { return 0 }

func outboxState(t *testing.T, pool *pgxpool.Pool, id uuid.UUID) (attempts int, sent bool, lastErr *string, due time.Time) {
	t.Helper()
	err := pool.QueryRow(context.Background(),
		`SELECT attempts, sent_at IS NOT NULL, last_error, next_attempt_at FROM outbox WHERE id = $1`, id).
		Scan(&attempts, &sent, &lastErr, &due)
	if err != nil {
		t.Fatal(err)
	}
	return
}

func TestDeliverOutboxSuccessAndFailure(t *testing.T) {
	pool, s, _ := startRun(t, &dag.Workflow{Name: "wf", Tasks: []dag.TaskSpec{spec("a")}}) // 1 event
	ctx := context.Background()

	// A failure: recorded, pushed back by the backoff, not delivered again
	// before then.
	d, err := s.DeliverOutbox(ctx, func(context.Context, store.OutboxEvent) error { return errors.New("503") },
		func(n int) time.Duration { return time.Hour })
	if err != nil || !d.Found || d.Err == nil || d.Event.Attempt != 1 || d.Event.Type != store.EventRunStarted {
		t.Fatalf("failed delivery = %+v, %v", d, err)
	}
	attempts, sent, lastErr, due := outboxState(t, pool, d.Event.ID)
	if attempts != 1 || sent || lastErr == nil || *lastErr != "503" || time.Until(due) < 50*time.Minute {
		t.Errorf("after failure: attempts %d, sent %v, last_error %v, due %v", attempts, sent, lastErr, due)
	}
	if d, _ := s.DeliverOutbox(ctx, func(context.Context, store.OutboxEvent) error { return nil }, noWait); d.Found {
		t.Error("event redelivered before its backoff passed")
	}

	// Due again: delivered, attempt 2, marked sent, never picked again.
	if _, err := pool.Exec(ctx, `UPDATE outbox SET next_attempt_at = now()`); err != nil {
		t.Fatal(err)
	}
	var seen store.OutboxEvent
	d, err = s.DeliverOutbox(ctx, func(_ context.Context, ev store.OutboxEvent) error { seen = ev; return nil }, noWait)
	if err != nil || !d.Found || d.Err != nil || seen.Attempt != 2 || seen.ID != d.Event.ID {
		t.Fatalf("delivery = %+v, %v (saw %+v)", d, err, seen)
	}
	if attempts, sent, lastErr, _ := outboxState(t, pool, d.Event.ID); attempts != 2 || !sent || lastErr != nil {
		t.Errorf("after success: attempts %d, sent %v, last_error %v", attempts, sent, lastErr)
	}
	if d, _ := s.DeliverOutbox(ctx, func(context.Context, store.OutboxEvent) error { return nil }, noWait); d.Found {
		t.Error("sent event delivered again")
	}
}

// SKIP LOCKED: while one relay is inside a delivery, another gets a
// different event (or none), never the same one, and never waits.
func TestDeliverOutboxSkipLocked(t *testing.T) {
	pool, s, def := setup(t, &dag.Workflow{Name: "wf", Tasks: []dag.TaskSpec{spec("a")}})
	newRun(t, s, def)
	newRun(t, s, def) // 2 run.started events
	ctx := context.Background()

	inside, release := make(chan uuid.UUID), make(chan struct{})
	done := make(chan error, 1)
	go func() {
		_, err := s.DeliverOutbox(ctx, func(_ context.Context, ev store.OutboxEvent) error {
			inside <- ev.ID
			<-release
			return nil
		}, noWait)
		done <- err
	}()
	first := <-inside

	start := time.Now()
	var second uuid.UUID
	d, err := s.DeliverOutbox(ctx, func(_ context.Context, ev store.OutboxEvent) error { second = ev.ID; return nil }, noWait)
	if err != nil || !d.Found || second == first {
		t.Fatalf("concurrent delivery = %+v, %v; first %s", d, err, first)
	}
	if time.Since(start) > time.Second {
		t.Error("the second relay waited on the first one's lock")
	}
	if d, _ := s.DeliverOutbox(ctx, func(context.Context, store.OutboxEvent) error { return nil }, noWait); d.Found {
		t.Error("third relay found an event: the locked one must be skipped")
	}

	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if n := countWhere(t, pool, `outbox`, `sent_at IS NOT NULL`); n != 2 {
		t.Errorf("%d sent, want 2", n)
	}
}

// A relay that dies mid-delivery (its transaction never commits) leaves the
// event unsent, so it is delivered again: at-least-once.
func TestDeliverOutboxCrashRedelivers(t *testing.T) {
	pool, s, _ := startRun(t, &dag.Workflow{Name: "wf", Tasks: []dag.TaskSpec{spec("a")}})
	ctx, cancel := context.WithCancel(context.Background())

	var delivered []uuid.UUID
	_, err := s.DeliverOutbox(ctx, func(_ context.Context, ev store.OutboxEvent) error {
		delivered = append(delivered, ev.ID) // the consumer got it...
		cancel()                             // ...and the relay dies before recording that
		return nil
	}, noWait)
	if err == nil {
		t.Fatal("DeliverOutbox committed with a cancelled context")
	}

	d, err := s.DeliverOutbox(context.Background(), func(_ context.Context, ev store.OutboxEvent) error {
		delivered = append(delivered, ev.ID)
		return nil
	}, noWait)
	if err != nil || !d.Found {
		t.Fatalf("redelivery = %+v, %v", d, err)
	}
	if len(delivered) != 2 || delivered[0] != delivered[1] || d.Event.Attempt != 1 {
		t.Errorf("deliveries %v (attempt %d), want the same event twice, both attempt 1", delivered, d.Event.Attempt)
	}
	if n := countWhere(t, pool, `outbox`, `sent_at IS NOT NULL`); n != 1 {
		t.Errorf("%d sent, want 1", n)
	}
}

func countWhere(t *testing.T, pool *pgxpool.Pool, table, where string) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(context.Background(), "SELECT count(*) FROM "+table+" WHERE "+where).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}
