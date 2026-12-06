package chaos

import (
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/schedule"
)

// Status of one check.
type Status string

const (
	Pass Status = "PASS"
	Fail Status = "FAIL"
	Skip Status = "SKIP" // could not be checked (say, the sink was unreachable)
)

// maxSamples is how many violations a result keeps to show.
const maxSamples = 5

// Result is the outcome of one check.
type Result struct {
	Invariant  string   `json:"invariant"` // design-plan §4.18 number and name
	Check      string   `json:"check"`
	Status     Status   `json:"status"`
	Violations int      `json:"violations"`
	Samples    []string `json:"samples,omitempty"`
	Detail     string   `json:"detail,omitempty"`
}

// Checker evaluates the invariants over one chaos session's runs.
//
// Every SQL check is written to return *violations*, one text row each: an
// empty result is a pass, and a failure comes with its evidence. They are
// read-only and safe to run against a live cluster.
type Checker struct {
	DB DB
	// Runs is the session's scope: the runs the generator created plus
	// the runs the chaos schedule fired. Older data in the database is
	// never judged.
	Runs []uuid.UUID
	// Schedule is the chaos schedule's name ("" if none).
	Schedule string
	// SinkIDs are the event IDs the webhook sink processed, in order (nil
	// with SinkErr set if it could not be read).
	SinkIDs []uuid.UUID
	SinkErr error
	// LeaderConflicts are epochs the Monitor saw with two holders.
	LeaderConflicts map[int64][]string
}

func (c *Checker) runIDs() []uuid.UUID { return c.Runs }

func (c *Checker) runIDStrings() []string {
	out := make([]string, len(c.Runs))
	for i, id := range c.Runs {
		out[i] = id.String()
	}
	return out
}

// violations runs a query whose rows are violations (one text column).
func (c *Checker) violations(ctx context.Context, inv, check, sql string, args ...any) Result {
	r := Result{Invariant: inv, Check: check}
	rows, err := c.DB.Query(ctx, sql, args...)
	if err != nil {
		r.Status, r.Detail = Fail, "query failed: "+err.Error()
		return r
	}
	defer rows.Close()
	for rows.Next() {
		var s string
		if err := rows.Scan(&s); err != nil {
			r.Status, r.Detail = Fail, "scan failed: "+err.Error()
			return r
		}
		r.Violations++
		if len(r.Samples) < maxSamples {
			r.Samples = append(r.Samples, s)
		}
	}
	if err := rows.Err(); err != nil {
		r.Status, r.Detail = Fail, "query failed: "+err.Error()
		return r
	}
	r.Status = Pass
	if r.Violations > 0 {
		r.Status = Fail
	}
	return r
}

// Quiesce waits until every run in scope is terminal and every outbox
// event about them is delivered, or until timeout. It reports what was
// still outstanding when it gave up; the checks then record the details.
func (c *Checker) Quiesce(ctx context.Context, timeout time.Duration) (running, unsent int, err error) {
	deadline := time.Now().Add(timeout)
	for {
		err = c.DB.QueryRow(ctx, `
			SELECT (SELECT count(*) FROM workflow_runs WHERE id = ANY($1) AND state = 'RUNNING'),
			       (SELECT count(*) FROM outbox WHERE sent_at IS NULL AND payload->>'run_id' = ANY($2))`,
			c.runIDs(), c.runIDStrings()).Scan(&running, &unsent)
		if err != nil {
			return 0, 0, err
		}
		if running == 0 && unsent == 0 {
			return 0, 0, nil
		}
		if time.Now().After(deadline) {
			return running, unsent, nil
		}
		select {
		case <-ctx.Done():
			return running, unsent, ctx.Err()
		case <-time.After(time.Second):
		}
	}
}

// Check runs every invariant.
func (c *Checker) Check(ctx context.Context) []Result {
	var out []Result
	out = append(out, c.liveness(ctx)...)
	out = append(out, c.ledger(ctx)...)
	out = append(out, c.dependencyOrder(ctx))
	out = append(out, c.singleLeader(ctx)...)
	out = append(out, c.cron(ctx)...)
	out = append(out, c.attempts(ctx))
	out = append(out, c.outbox(ctx)...)
	return out
}

// 1. Liveness: every submitted workflow reaches a terminal state.
func (c *Checker) liveness(ctx context.Context) []Result {
	const inv = "1 liveness"
	return []Result{
		c.violations(ctx, inv, "every run is terminal", `
			SELECT id::text || ' state=' || state || ' created_at=' || created_at
			FROM workflow_runs
			WHERE id = ANY($1) AND state NOT IN ('SUCCEEDED', 'FAILED')
			ORDER BY created_at`, c.runIDs()),
		// A terminal run with a live task means finishRunIfDone fired
		// early, or a task moved after its run ended.
		c.violations(ctx, inv, "no live task in a terminal run", `
			SELECT t.idempotency_key || ' task=' || t.state || ' run=' || r.state
			FROM tasks t JOIN workflow_runs r ON r.id = t.run_id
			WHERE r.id = ANY($1) AND r.state <> 'RUNNING'
			  AND t.state NOT IN ('SUCCEEDED', 'FAILED', 'SKIPPED')`, c.runIDs()),
	}
}

// 2. No duplicate effects: one ledger row per task key, and the total is
// what the successful runs promised.
func (c *Checker) ledger(ctx context.Context) []Result {
	const inv = "2 no duplicate effects"
	dup := c.violations(ctx, inv, "no duplicate ledger entries per task", `
		SELECT l.task_key || ' rows=' || count(*) || ' by attempts=' || string_agg(l.attempt::text, ',' ORDER BY l.id)
		FROM ledger l
		WHERE l.task_key IN (SELECT idempotency_key FROM tasks WHERE run_id = ANY($1))
		GROUP BY l.task_key
		HAVING count(*) > 1`, c.runIDs())

	// A succeeded ledger task wrote exactly once, for its amount; a task
	// that never ran (skipped, or no attempt at all) wrote nothing. A task
	// that failed may have written once: its write landed and a later step
	// failed. That is allowed, but only once (the duplicate check).
	exact := c.violations(ctx, inv, "each ledger task wrote exactly its amount", `
		SELECT t.idempotency_key || ' state=' || t.state || ' rows=' || w.n
		       || ' total=' || coalesce(w.total, 0) || ' want=' || (t.input->>'amount')
		FROM tasks t
		CROSS JOIN LATERAL (
			SELECT count(*) AS n, sum(amount) AS total FROM ledger WHERE task_key = t.idempotency_key
		) w
		WHERE t.run_id = ANY($1)
		  AND t.task_type IN ('ledger_write', 'ledger_write_unsafe')
		  AND (   (t.state = 'SUCCEEDED' AND (w.n <> 1 OR w.total <> (t.input->>'amount')::bigint))
		       OR (w.n > 0 AND NOT EXISTS (SELECT 1 FROM task_attempts a WHERE a.task_id = t.id)))`,
		c.runIDs())

	total := Result{Invariant: inv, Check: "ledger total = succeeded runs x amount per run"}
	var succeeded int64
	var got int64
	err := c.DB.QueryRow(ctx, `
		SELECT count(*)
		FROM workflow_runs r JOIN workflow_definitions d ON d.id = r.definition_id
		WHERE r.id = ANY($1) AND r.state = 'SUCCEEDED' AND d.name = $2`,
		c.runIDs(), MixedWorkflow).Scan(&succeeded)
	if err == nil {
		err = c.DB.QueryRow(ctx, `
			SELECT coalesce(sum(l.amount), 0)
			FROM workflow_runs r
			JOIN workflow_definitions d ON d.id = r.definition_id AND d.name = $2
			JOIN tasks t ON t.run_id = r.id
			JOIN ledger l ON l.task_key = t.idempotency_key
			WHERE r.id = ANY($1) AND r.state = 'SUCCEEDED'`,
			c.runIDs(), MixedWorkflow).Scan(&got)
	}
	want := succeeded * AmountPerRun()
	switch {
	case err != nil:
		total.Status, total.Detail = Fail, "query failed: "+err.Error()
	case got != want:
		total.Status, total.Violations = Fail, 1
		total.Detail = fmt.Sprintf("ledger total %d for %d succeeded runs, want %d x %d = %d (off by %+d)",
			got, succeeded, succeeded, AmountPerRun(), want, got-want)
	default:
		total.Status = Pass
		total.Detail = fmt.Sprintf("%d succeeded runs x %d = %d", succeeded, AmountPerRun(), want)
	}
	return []Result{dup, exact, total}
}

// 3. Dependency order: for every edge parent -> child, the child's first
// attempt started no earlier than the parent's success.
func (c *Checker) dependencyOrder(ctx context.Context) Result {
	return c.violations(ctx, "3 dependency order", "child starts after parent succeeded", `
		SELECT p.idempotency_key || ' -> ' || ch.name || ' parent=' || p.state
		       || ' parent_finished=' || coalesce(p.finished_at::text, '-')
		       || ' child_first_start=' || a.first_start
		FROM tasks p
		JOIN task_dependencies d ON d.parent_task_id = p.id
		JOIN tasks ch ON ch.id = d.child_task_id
		CROSS JOIN LATERAL (
			SELECT min(started_at) AS first_start FROM task_attempts WHERE task_id = ch.id
		) a
		WHERE p.run_id = ANY($1)
		  AND a.first_start IS NOT NULL
		  AND (p.state <> 'SUCCEEDED' OR a.first_start < p.finished_at)`, c.runIDs())
}

// 4. Single leader per epoch.
func (c *Checker) singleLeader(ctx context.Context) []Result {
	const inv = "4 single leader per epoch"
	terms := c.violations(ctx, inv, "each epoch granted to one holder (leader_terms)", `
		SELECT name || ' epoch=' || epoch || ' holders=' || string_agg(DISTINCT holder_id, ',')
		FROM leader_terms
		GROUP BY name, epoch
		HAVING count(DISTINCT holder_id) > 1`)

	// Leader-written rows must carry an epoch that was actually granted,
	// and per schedule the epochs never go backwards: a fire from an older
	// term after a newer term's fire is a stale leader's write that got
	// past the fence.
	granted := c.violations(ctx, inv, "every fire's epoch was granted", `
		SELECT f.schedule_id || ' @' || f.scheduled_for || ' epoch=' || f.leader_epoch
		FROM schedule_fires f
		WHERE f.run_id = ANY($1)
		  AND NOT EXISTS (SELECT 1 FROM leader_terms t WHERE t.name = $2 AND t.epoch = f.leader_epoch)`,
		c.runIDs(), LeaderLease)
	order := c.violations(ctx, inv, "fire epochs never go backwards", `
		SELECT schedule_id || ' @' || scheduled_for || ' epoch=' || leader_epoch || ' after epoch=' || prev
		FROM (
			SELECT f.*, lag(f.leader_epoch) OVER (PARTITION BY f.schedule_id ORDER BY f.scheduled_for) AS prev
			FROM schedule_fires f WHERE f.run_id = ANY($1)
		) x
		WHERE prev > leader_epoch`, c.runIDs())

	seen := Result{Invariant: inv, Check: "each epoch observed with one holder (monitor)", Status: Pass}
	for e, hs := range c.LeaderConflicts {
		seen.Violations++
		if len(seen.Samples) < maxSamples {
			seen.Samples = append(seen.Samples, fmt.Sprintf("epoch=%d holders=%v", e, hs))
		}
	}
	if seen.Violations > 0 {
		seen.Status = Fail
	}
	return []Result{terms, granted, order, seen}
}

// 5. No double cron fire, and no gaps.
func (c *Checker) cron(ctx context.Context) []Result {
	const inv = "5 cron fires"
	if c.Schedule == "" {
		return []Result{{Invariant: inv, Check: "fires", Status: Skip, Detail: "no chaos schedule"}}
	}
	var (
		id                    uuid.UUID
		expr                  string
		created, lastFiredFor time.Time
	)
	err := c.DB.QueryRow(ctx, `
		SELECT id, cron_expr, created_at, last_fired_for FROM schedules WHERE name = $1`, c.Schedule).
		Scan(&id, &expr, &created, &lastFiredFor)
	if err != nil {
		return []Result{{Invariant: inv, Check: "fires", Status: Fail, Detail: "read schedule: " + err.Error()}}
	}

	dup := c.violations(ctx, inv, "one fire per logical time, one run per fire", `
		SELECT scheduled_for::text || ' fires=' || count(*) || ' runs=' || count(DISTINCT run_id)
		FROM schedule_fires WHERE schedule_id = $1
		GROUP BY scheduled_for
		HAVING count(*) > 1 OR count(DISTINCT run_id) <> count(*)`, id)

	gaps := Result{Invariant: inv, Check: "no gaps in expected fire times"}
	fired := map[time.Time]bool{}
	rows, err := c.DB.Query(ctx, `SELECT scheduled_for FROM schedule_fires WHERE schedule_id = $1`, id)
	if err == nil {
		var ts []time.Time
		ts, err = pgx.CollectRows(rows, pgx.RowTo[time.Time])
		for _, t := range ts {
			fired[t.UTC()] = true
		}
	}
	cr, perr := schedule.Parse(expr)
	switch {
	case err != nil:
		gaps.Status, gaps.Detail = Fail, "read fires: "+err.Error()
	case perr != nil:
		gaps.Status, gaps.Detail = Fail, "parse cron: "+perr.Error()
	default:
		// The schedule starts at created_at (last_fired_for's first
		// value), so every grid time in (created_at, last_fired_for] must
		// have fired. Fires past last_fired_for would be bookkeeping bugs.
		expected := 0
		for t := cr.Next(created); !t.IsZero() && !t.After(lastFiredFor); t = cr.Next(t) {
			expected++
			if !fired[t.UTC()] {
				gaps.Violations++
				if len(gaps.Samples) < maxSamples {
					gaps.Samples = append(gaps.Samples, "missing fire "+t.UTC().Format(time.RFC3339))
				}
			}
			delete(fired, t.UTC())
		}
		for t := range fired { // left over: not on the grid, or past last_fired_for
			gaps.Violations++
			if len(gaps.Samples) < maxSamples {
				gaps.Samples = append(gaps.Samples, "unexpected fire "+t.Format(time.RFC3339))
			}
		}
		gaps.Status = Pass
		if gaps.Violations > 0 {
			gaps.Status = Fail
		}
		gaps.Detail = fmt.Sprintf("%d fires expected in (%s, %s]", expected,
			created.UTC().Format(time.TimeOnly), lastFiredFor.UTC().Format(time.TimeOnly))
	}
	return []Result{dup, gaps}
}

// 6. Attempt accounting.
//
// The rule (my-design): every claim consumes one attempt; only a graceful
// release (RELEASED) gives it back; a lease expiry does not. So the
// attempts that consumed budget are exactly the non-RELEASED rows, that
// count is attempt_count, and it never exceeds max_attempts. And whatever
// the faults, at most one attempt of a task ever succeeds.
func (c *Checker) attempts(ctx context.Context) Result {
	return c.violations(ctx, "6 attempt accounting", "attempts within policy, at most one success", `
		SELECT t.idempotency_key || ' state=' || t.state || ' attempt_count=' || t.attempt_count
		       || ' max=' || t.max_attempts || ' consuming=' || a.consuming
		       || ' succeeded=' || a.succeeded || ' running=' || a.running
		FROM tasks t
		CROSS JOIN LATERAL (
			SELECT count(*) FILTER (WHERE state <> 'RELEASED')  AS consuming,
			       count(*) FILTER (WHERE state = 'SUCCEEDED') AS succeeded,
			       count(*) FILTER (WHERE state = 'RUNNING')   AS running
			FROM task_attempts WHERE task_id = t.id
		) a
		WHERE t.run_id = ANY($1)
		  AND (   t.attempt_count > t.max_attempts
		       OR a.consuming > t.max_attempts
		       OR a.consuming <> t.attempt_count
		       OR a.succeeded > 1
		       OR (t.state = 'SUCCEEDED') <> (a.succeeded = 1)
		       OR (t.state <> 'RUNNING' AND a.running > 0))`, c.runIDs())
}

// 7. Outbox: an event for every transition, every event delivered, none
// applied twice.
func (c *Checker) outbox(ctx context.Context) []Result {
	const inv = "7 outbox"
	runEvents := c.violations(ctx, inv, "one run.started and one run.finished per run", `
		WITH ev AS (
			SELECT payload->>'run_id' AS run_id,
			       count(*) FILTER (WHERE event_type = 'run.started')  AS started,
			       count(*) FILTER (WHERE event_type = 'run.finished') AS finished
			FROM outbox WHERE payload->>'run_id' = ANY($2)
			GROUP BY 1
		)
		SELECT r.id::text || ' state=' || r.state || ' run.started=' || coalesce(ev.started, 0)
		       || ' run.finished=' || coalesce(ev.finished, 0)
		FROM workflow_runs r LEFT JOIN ev ON ev.run_id = r.id::text
		WHERE r.id = ANY($1)
		  AND (coalesce(ev.started, 0) <> 1
		       OR coalesce(ev.finished, 0) <> CASE WHEN r.state = 'RUNNING' THEN 0 ELSE 1 END)`,
		c.runIDs(), c.runIDStrings())
	taskEvents := c.violations(ctx, inv, "one task.succeeded per succeeded task", `
		WITH ev AS (
			SELECT payload->>'task_id' AS task_id, count(*) AS n
			FROM outbox WHERE event_type = 'task.succeeded' AND payload->>'run_id' = ANY($2)
			GROUP BY 1
		)
		SELECT t.idempotency_key || ' state=' || t.state || ' task.succeeded=' || coalesce(ev.n, 0)
		FROM tasks t LEFT JOIN ev ON ev.task_id = t.id::text
		WHERE t.run_id = ANY($1)
		  AND coalesce(ev.n, 0) <> CASE WHEN t.state = 'SUCCEEDED' THEN 1 ELSE 0 END`,
		c.runIDs(), c.runIDStrings())
	unsent := c.violations(ctx, inv, "every event delivered", `
		SELECT id::text || ' ' || event_type || ' attempts=' || attempts || ' last_error=' || coalesce(last_error, '-')
		FROM outbox
		WHERE sent_at IS NULL AND payload->>'run_id' = ANY($1)`, c.runIDStrings())

	return append([]Result{runEvents, taskEvents, unsent}, c.sink(ctx)...)
}

// sink compares the outbox with what the consumer saw.
func (c *Checker) sink(ctx context.Context) []Result {
	const inv = "7 outbox"
	twice := Result{Invariant: inv, Check: "sink applied no event twice"}
	seenAll := Result{Invariant: inv, Check: "sink saw every delivered event"}
	if c.SinkErr != nil {
		twice.Status, twice.Detail = Skip, "sink unreachable: "+c.SinkErr.Error()
		seenAll.Status, seenAll.Detail = Skip, twice.Detail
		return []Result{twice, seenAll}
	}

	applied := map[uuid.UUID]int{}
	for _, id := range c.SinkIDs {
		applied[id]++
	}
	for id, n := range applied {
		if n > 1 {
			twice.Violations++
			if len(twice.Samples) < maxSamples {
				twice.Samples = append(twice.Samples, fmt.Sprintf("event %s applied %d times", id, n))
			}
		}
	}
	twice.Status = Pass
	if twice.Violations > 0 {
		twice.Status = Fail
	}

	rows, err := c.DB.Query(ctx, `
		SELECT id FROM outbox WHERE sent_at IS NOT NULL AND payload->>'run_id' = ANY($1)`, c.runIDStrings())
	var sent []uuid.UUID
	if err == nil {
		sent, err = pgx.CollectRows(rows, pgx.RowTo[uuid.UUID])
	}
	if err != nil {
		seenAll.Status, seenAll.Detail = Fail, "query failed: "+err.Error()
		return []Result{twice, seenAll}
	}
	slices.SortFunc(sent, func(a, b uuid.UUID) int { return slices.Compare(a[:], b[:]) })
	for _, id := range sent {
		if applied[id] == 0 {
			seenAll.Violations++
			if len(seenAll.Samples) < maxSamples {
				seenAll.Samples = append(seenAll.Samples, "event "+id.String()+" marked sent, never seen by the sink")
			}
		}
	}
	seenAll.Status = Pass
	if seenAll.Violations > 0 {
		seenAll.Status = Fail
		seenAll.Detail = "the sink keeps its seen-set in memory: if it restarted during the run, this is expected"
	}
	seenAll.Detail = fmt.Sprintf("%d delivered events in scope. %s", len(sent), seenAll.Detail)
	return []Result{twice, seenAll}
}

// ScheduleRuns returns the runs a schedule fired.
func ScheduleRuns(ctx context.Context, db DB, name string) ([]uuid.UUID, error) {
	rows, err := db.Query(ctx, `
		SELECT f.run_id FROM schedule_fires f JOIN schedules s ON s.id = f.schedule_id
		WHERE s.name = $1 ORDER BY f.scheduled_for`, name)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[uuid.UUID])
}

// RunStates counts the runs in scope by state.
func RunStates(ctx context.Context, db DB, runs []uuid.UUID) (map[string]int, error) {
	rows, err := db.Query(ctx, `SELECT state, count(*) FROM workflow_runs WHERE id = ANY($1) GROUP BY state`, runs)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]int{}
	for rows.Next() {
		var s string
		var n int
		if err := rows.Scan(&s, &n); err != nil {
			return nil, err
		}
		out[s] = n
	}
	return out, rows.Err()
}
