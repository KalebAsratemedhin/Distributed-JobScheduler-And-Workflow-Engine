//go:build integration

package chaos_test

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/chaos"
	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/ledger"
	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/store"
	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/testdb"
)

// runToCompletion creates one run of the mixed workflow and executes it
// in-process: claim, perform the ledger side effect the way ledger_write
// does (with the task's key), complete. It returns the run ID.
func runToCompletion(t *testing.T, pool *pgxpool.Pool) uuid.UUID {
	t.Helper()
	ctx := context.Background()
	s := store.New(pool)
	l := ledger.New(pool)

	wf := chaos.MixedDefinition(false)
	def, err := s.CreateDefinition(ctx, &wf)
	if err != nil {
		t.Fatal(err)
	}
	run, _, err := s.CreateRun(ctx, store.CreateRunParams{DefinitionID: def.ID})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 50; i++ {
		claimed, err := s.Claim(ctx, "test-worker", 10, time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		if len(claimed) == 0 {
			break
		}
		for _, c := range claimed {
			if c.Type == "ledger_write" {
				var p struct {
					Account string `json:"account"`
					Amount  int64  `json:"amount"`
				}
				if err := json.Unmarshal(c.Input, &p); err != nil {
					t.Fatal(err)
				}
				if _, err := l.Append(ctx, ledger.Entry{IdempotencyKey: c.IdempotencyKey, TaskKey: c.IdempotencyKey,
					Attempt: c.Attempt, Account: p.Account, Amount: p.Amount}); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := s.Complete(ctx, c.ID, c.AttemptID, nil); err != nil {
				t.Fatal(err)
			}
		}
	}
	var state string
	if err := pool.QueryRow(ctx, `SELECT state FROM workflow_runs WHERE id = $1`, run.ID).Scan(&state); err != nil {
		t.Fatal(err)
	}
	if state != "SUCCEEDED" {
		t.Fatalf("run state = %s, want SUCCEEDED", state)
	}
	return run.ID
}

// outboxIDs plays the sink: every event in the outbox, each seen once.
func outboxIDs(t *testing.T, pool *pgxpool.Pool) []uuid.UUID {
	t.Helper()
	ctx := context.Background()
	if _, err := pool.Exec(ctx, `UPDATE outbox SET attempts = 1, sent_at = now()`); err != nil {
		t.Fatal(err)
	}
	rows, err := pool.Query(ctx, `SELECT id FROM outbox`)
	if err != nil {
		t.Fatal(err)
	}
	ids, err := pgx.CollectRows(rows, pgx.RowTo[uuid.UUID])
	if err != nil {
		t.Fatal(err)
	}
	return ids
}

func byCheck(results []chaos.Result) map[string]chaos.Result {
	m := map[string]chaos.Result{}
	for _, r := range results {
		m[r.Check] = r
	}
	return m
}

func failing(results []chaos.Result) []string {
	var out []string
	for _, r := range results {
		if r.Status == chaos.Fail {
			out = append(out, r.Check+": "+r.Detail+" "+strings.Join(r.Samples, "; "))
		}
	}
	return out
}

func TestCheckerPassesCleanRun(t *testing.T) {
	pool := testdb.New(t)
	ctx := context.Background()
	runID := runToCompletion(t, pool)
	if _, _, err := store.New(pool).AcquireLeadership(ctx, chaos.LeaderLease, "leader-a", time.Hour); err != nil {
		t.Fatal(err)
	}

	c := &chaos.Checker{DB: pool, Runs: []uuid.UUID{runID}, SinkIDs: outboxIDs(t, pool)}
	if running, unsent, err := c.Quiesce(ctx, time.Second); err != nil || running+unsent != 0 {
		t.Fatalf("quiesce: running=%d unsent=%d err=%v", running, unsent, err)
	}
	results := c.Check(ctx)
	if f := failing(results); len(f) > 0 {
		t.Fatalf("clean run failed checks:\n%s", strings.Join(f, "\n"))
	}
	if got := byCheck(results)["ledger total = succeeded runs x amount per run"]; got.Status != chaos.Pass {
		t.Errorf("total: %+v", got)
	}
}

// Each planted violation must be caught by its check, and only by the
// checks that should see it. This is what makes a green chaos report mean
// something.
func TestCheckerCatchesPlantedViolations(t *testing.T) {
	ctx := context.Background()

	cases := []struct {
		name  string
		plant func(t *testing.T, pool *pgxpool.Pool, runID uuid.UUID)
		want  []string // checks that must FAIL
	}{
		{
			name: "duplicate side effect (an unsafe retry)",
			plant: func(t *testing.T, pool *pgxpool.Pool, runID uuid.UUID) {
				exec(t, pool, `INSERT INTO ledger (idempotency_key, task_key, attempt, account, amount)
					VALUES (NULL, $1 || ':settle', 2, 'chaos', 1000)`, runID.String())
			},
			want: []string{
				"no duplicate ledger entries per task",
				"each ledger task wrote exactly its amount",
				"ledger total = succeeded runs x amount per run",
			},
		},
		{
			name: "child started before its parent succeeded",
			plant: func(t *testing.T, pool *pgxpool.Pool, runID uuid.UUID) {
				exec(t, pool, `UPDATE task_attempts SET started_at = started_at - interval '1 hour'
					WHERE task_id = (SELECT id FROM tasks WHERE run_id = $1 AND name = 'join')`, runID)
			},
			want: []string{"child starts after parent succeeded"},
		},
		{
			name: "two holders for one epoch",
			plant: func(t *testing.T, pool *pgxpool.Pool, _ uuid.UUID) {
				exec(t, pool, `INSERT INTO leader_terms (name, epoch, holder_id)
					SELECT name, epoch, 'impostor' FROM leader_terms LIMIT 1`)
			},
			want: []string{"each epoch granted to one holder (leader_terms)"},
		},
		{
			name: "a second successful attempt (zombie write accepted)",
			plant: func(t *testing.T, pool *pgxpool.Pool, runID uuid.UUID) {
				exec(t, pool, `INSERT INTO task_attempts (task_id, attempt_number, worker_id, state, finished_at)
					SELECT id, 2, 'zombie', 'SUCCEEDED', now() FROM tasks WHERE run_id = $1 AND name = 'start'`, runID)
			},
			want: []string{"attempts within policy, at most one success"},
		},
		{
			name: "event lost: committed transition without its event",
			plant: func(t *testing.T, pool *pgxpool.Pool, runID uuid.UUID) {
				exec(t, pool, `DELETE FROM outbox WHERE event_type = 'run.finished' AND payload->>'run_id' = $1`,
					runID.String())
			},
			want: []string{"one run.started and one run.finished per run"},
		},
		{
			name: "run stuck",
			plant: func(t *testing.T, pool *pgxpool.Pool, runID uuid.UUID) {
				exec(t, pool, `UPDATE workflow_runs SET state = 'RUNNING', finished_at = NULL WHERE id = $1`, runID)
			},
			// The run.finished event now exists for a run that, as far as
			// the database says, never finished: caught too.
			want: []string{"every run is terminal", "one run.started and one run.finished per run"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pool := testdb.New(t)
			runID := runToCompletion(t, pool)
			if _, _, err := store.New(pool).AcquireLeadership(ctx, chaos.LeaderLease, "leader-a", time.Hour); err != nil {
				t.Fatal(err)
			}
			sink := outboxIDs(t, pool)
			tc.plant(t, pool, runID)

			results := (&chaos.Checker{DB: pool, Runs: []uuid.UUID{runID}, SinkIDs: sink}).Check(ctx)
			got := byCheck(results)
			for _, w := range tc.want {
				if got[w].Status != chaos.Fail {
					t.Errorf("%q = %s, want FAIL", w, got[w].Status)
				}
			}
			for _, r := range results {
				if r.Status == chaos.Fail && !contains(tc.want, r.Check) {
					t.Errorf("unexpected FAIL of %q: %s %v", r.Check, r.Detail, r.Samples)
				}
			}
		})
	}
}

func TestCheckerSinkAppliedTwice(t *testing.T) {
	pool := testdb.New(t)
	ctx := context.Background()
	runID := runToCompletion(t, pool)
	sink := outboxIDs(t, pool)
	sink = append(sink, sink[0]) // the sink processed one event twice

	got := byCheck((&chaos.Checker{DB: pool, Runs: []uuid.UUID{runID}, SinkIDs: sink}).Check(ctx))
	if r := got["sink applied no event twice"]; r.Status != chaos.Fail || r.Violations != 1 {
		t.Errorf("applied twice: %+v", r)
	}
	// And one the sink never saw.
	got = byCheck((&chaos.Checker{DB: pool, Runs: []uuid.UUID{runID}, SinkIDs: sink[1 : len(sink)-1]}).Check(ctx))
	if r := got["sink saw every delivered event"]; r.Status != chaos.Fail {
		t.Errorf("unseen event: %+v", r)
	}
}

func exec(t *testing.T, pool *pgxpool.Pool, sql string, args ...any) {
	t.Helper()
	if _, err := pool.Exec(context.Background(), sql, args...); err != nil {
		t.Fatalf("plant: %v", err)
	}
}

func contains(list []string, s string) bool {
	for _, x := range list {
		if x == s {
			return true
		}
	}
	return false
}
