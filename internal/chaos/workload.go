package chaos

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"net/url"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"

	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/dag"
)

// Workflow names the harness registers. Each POST /workflows makes a new
// version; runs always use the latest, which is the one just registered.
const (
	MixedWorkflow = "chaos-mixed"
	TickWorkflow  = "chaos-tick"
)

// Ledger amounts of the mixed workflow, by task name, in cents. Every run
// that succeeds adds exactly their sum to the ledger: that is the "known
// expected effect" the checker holds the engine to.
var ledgerAmounts = map[string]int64{
	"pay-a":  100,
	"pay-b":  250,
	"pay-c":  400,
	"settle": 1000,
}

// AmountPerRun is what one successful mixed run writes to the ledger.
func AmountPerRun() int64 {
	var sum int64
	for _, a := range ledgerAmounts {
		sum += a
	}
	return sum
}

// MixedDefinition is the workload's DAG:
//
//	         ┌─ pay-a  (ledger_write) ─┐
//	         ├─ pay-b  (ledger_write) ─┤
//	start ───┼─ pay-c  (ledger_write) ─┼── join ── settle (ledger_write)
//	         ├─ slow   (sleep)        ─┤
//	         └─ flaky  (flaky, p=0.3) ─┘
//
// Fan-out and fan-in exercise dependency order; the ledger tasks hold
// their attempt open after writing, so a fault in that window forces a
// retry that writes again (only the idempotency key keeps it single);
// flaky exercises the retry path. Every task gets a generous retry budget:
// a lease expiry costs an attempt, and under continuous faults a task can
// lose several.
//
// unsafe swaps settle to ledger_write_unsafe. That run is *expected* to
// fail the ledger invariant: it is the negative control proving the checker
// can see a duplicate.
func MixedDefinition(unsafe bool) dag.Workflow {
	retry := &dag.RetryPolicy{
		MaxAttempts: 10,
		BaseDelay:   dag.Duration(200 * time.Millisecond),
		MaxDelay:    dag.Duration(2 * time.Second),
	}
	timeout := dag.Duration(30 * time.Second)
	params := func(v any) json.RawMessage {
		b, _ := json.Marshal(v)
		return b
	}
	ledger := func(name string, deps ...string) dag.TaskSpec {
		typ := "ledger_write"
		if unsafe && name == "settle" {
			typ = "ledger_write_unsafe"
		}
		return dag.TaskSpec{
			Name: name, Type: typ, DependsOn: deps, Retry: retry, Timeout: timeout,
			Params: params(map[string]any{"account": "chaos", "amount": ledgerAmounts[name], "hold": "300ms"}),
		}
	}
	return dag.Workflow{
		Name: MixedWorkflow,
		Tasks: []dag.TaskSpec{
			{Name: "start", Type: "echo", Retry: retry, Timeout: timeout},
			ledger("pay-a", "start"),
			ledger("pay-b", "start"),
			ledger("pay-c", "start"),
			{Name: "slow", Type: "sleep", DependsOn: []string{"start"}, Retry: retry, Timeout: timeout,
				Params: params(map[string]string{"duration": "500ms"})},
			{Name: "flaky", Type: "flaky", DependsOn: []string{"start"}, Retry: retry, Timeout: timeout,
				Params: params(map[string]float64{"failure_probability": 0.3})},
			{Name: "join", Type: "echo", DependsOn: []string{"pay-a", "pay-b", "pay-c", "slow", "flaky"},
				Retry: retry, Timeout: timeout},
			ledger("settle", "join"),
		},
	}
}

// TickDefinition is the one-task workflow the chaos schedule fires.
func TickDefinition() dag.Workflow {
	return dag.Workflow{
		Name: TickWorkflow,
		Tasks: []dag.TaskSpec{{
			Name: "tick", Type: "echo", Timeout: dag.Duration(30 * time.Second),
			Retry: &dag.RetryPolicy{MaxAttempts: 10, BaseDelay: dag.Duration(200 * time.Millisecond),
				MaxDelay: dag.Duration(2 * time.Second)},
		}},
	}
}

// Client is the harness's view of the engine API.
type Client struct {
	BaseURL string
	HTTP    *http.Client
}

// apiError is a non-2xx answer.
type apiError struct {
	Status int
	Body   string
}

func (e *apiError) Error() string { return fmt.Sprintf("api: %d %s", e.Status, e.Body) }

// retryable: transport errors and 5xx. A 4xx means our request is wrong;
// retrying it would only repeat the answer.
func retryable(err error) bool {
	var ae *apiError
	if errors.As(err, &ae) {
		return ae.Status >= 500
	}
	return err != nil
}

// do sends one request and decodes a 2xx JSON answer into out.
func (c *Client) do(ctx context.Context, method, path string, header http.Header, body, out any) (int, error) {
	var rd io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return 0, err
		}
		rd = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.BaseURL+path, rd)
	if err != nil {
		return 0, err
	}
	for k, v := range header {
		req.Header[k] = v
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
	if resp.StatusCode/100 != 2 {
		return resp.StatusCode, &apiError{Status: resp.StatusCode, Body: string(bytes.TrimSpace(b))}
	}
	if out != nil {
		if err := json.Unmarshal(b, out); err != nil {
			return resp.StatusCode, fmt.Errorf("decode %s %s: %w", method, path, err)
		}
	}
	return resp.StatusCode, nil
}

// withRetry calls fn until it succeeds, fails with a non-retryable error,
// or attempts run out, backing off between tries.
func withRetry(ctx context.Context, attempts int, fn func() error) (retries int, err error) {
	delay := 100 * time.Millisecond
	for i := 0; ; i++ {
		err = fn()
		if err == nil || !retryable(err) || i == attempts-1 {
			return i, err
		}
		select {
		case <-ctx.Done():
			return i, ctx.Err()
		case <-time.After(delay):
		}
		delay = min(2*delay, 3*time.Second)
	}
}

// WaitHealthy polls GET /healthz until it answers 2xx or ctx ends.
func (c *Client) WaitHealthy(ctx context.Context) error {
	for {
		if _, err := c.do(ctx, http.MethodGet, "/healthz", nil, nil, nil); err == nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("api at %s never became healthy: %w", c.BaseURL, ctx.Err())
		case <-time.After(500 * time.Millisecond):
		}
	}
}

// RegisterWorkflow stores wf as the latest version of its name.
func (c *Client) RegisterWorkflow(ctx context.Context, wf dag.Workflow) error {
	_, err := withRetry(ctx, 10, func() error {
		_, err := c.do(ctx, http.MethodPost, "/workflows", nil, wf, nil)
		return err
	})
	if err != nil {
		return fmt.Errorf("register workflow %s: %w", wf.Name, err)
	}
	return nil
}

// CreateSchedule creates an enabled cron schedule (catch-up "all": every
// logical fire time must fire, which is what the gap check holds it to).
func (c *Client) CreateSchedule(ctx context.Context, name, workflow, cron string) error {
	body := map[string]any{"name": name, "workflow": workflow, "cron": cron, "catch_up": "all"}
	_, err := withRetry(ctx, 10, func() error {
		status, err := c.do(ctx, http.MethodPost, "/schedules", nil, body, nil)
		if status == http.StatusConflict {
			return nil // a retried create whose first try landed
		}
		return err
	})
	if err != nil {
		return fmt.Errorf("create schedule %s: %w", name, err)
	}
	return nil
}

// DisableSchedule switches a schedule off (idempotent).
func (c *Client) DisableSchedule(ctx context.Context, name string) error {
	_, err := withRetry(ctx, 10, func() error {
		_, err := c.do(ctx, http.MethodPost, "/schedules/"+url.PathEscape(name)+"/disable", nil, nil, nil)
		return err
	})
	if err != nil {
		return fmt.Errorf("disable schedule %s: %w", name, err)
	}
	return nil
}

// SubmitStats describes one Submit.
type SubmitStats struct {
	Submitted int // runs the API confirmed
	Replays   int // answers that were 200 (the key already had a run)
	Retries   int // requests sent again after an error
	Errors    int // runs never confirmed
}

// Submit creates n runs of the mixed workflow, at most perSecond per
// second, with idempotency keys "<session>-run-<i>". The key makes the
// generator safe to retry: a request whose answer was lost and is sent
// again gets the run the first one created (200), never a second run. It
// returns the IDs of every confirmed run, in submission order.
func (c *Client) Submit(ctx context.Context, session string, n int, perSecond float64, concurrency int) ([]uuid.UUID, SubmitStats) {
	if perSecond <= 0 {
		perSecond = 1e6 // no limit
	}
	tick := time.NewTicker(time.Duration(float64(time.Second) / perSecond))
	defer tick.Stop()
	ids := make([]uuid.UUID, n)
	var replays, retries, errs atomic.Int64

	work := make(chan int)
	var wg sync.WaitGroup
	for range max(concurrency, 1) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range work {
				key := fmt.Sprintf("%s-run-%05d", session, i)
				h := http.Header{"Idempotency-Key": {key}}
				body := map[string]any{"input": map[string]any{"i": i, "session": session}}
				var resp struct {
					ID uuid.UUID `json:"id"`
				}
				r, err := withRetry(ctx, 20, func() error {
					status, err := c.do(ctx, http.MethodPost, "/workflows/"+MixedWorkflow+"/runs", h, body, &resp)
					if err == nil && status == http.StatusOK {
						replays.Add(1)
					}
					return err
				})
				retries.Add(int64(r))
				if err != nil {
					errs.Add(1)
					continue
				}
				ids[i] = resp.ID
			}
		}()
	}
feed:
	for i := range n {
		if i > 0 {
			select {
			case <-ctx.Done():
				break feed
			case <-tick.C:
			}
		}
		work <- i
	}
	close(work)
	wg.Wait()

	out := make([]uuid.UUID, 0, n)
	for _, id := range ids {
		if id != uuid.Nil {
			out = append(out, id)
		}
	}
	return out, SubmitStats{
		Submitted: len(out), Replays: int(replays.Load()), Retries: int(retries.Load()),
		Errors: n - len(out),
	}
}

// SinkEvents fetches what the webhook sink recorded: the IDs of the events
// it processed, in arrival order (a duplicate ID here means an event was
// applied twice), plus its own counters.
func SinkEvents(ctx context.Context, hc *http.Client, sinkURL string) (ids []uuid.UUID, deliveries, duplicates int, err error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, sinkURL, nil)
	if err != nil {
		return nil, 0, 0, err
	}
	resp, err := hc.Do(req)
	if err != nil {
		return nil, 0, 0, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, 0, 0, fmt.Errorf("sink: %s", resp.Status)
	}
	var st struct {
		Deliveries int `json:"deliveries"`
		Duplicates int `json:"duplicates"`
		Events     []struct {
			ID uuid.UUID `json:"id"`
		} `json:"events"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&st); err != nil {
		return nil, 0, 0, fmt.Errorf("sink: decode: %w", err)
	}
	ids = make([]uuid.UUID, len(st.Events))
	for i, e := range st.Events {
		ids[i] = e.ID
	}
	return ids, st.Deliveries, st.Duplicates, nil
}

// jitter returns d scaled by a random factor in [1-f, 1+f].
func jitter(r *rand.Rand, d time.Duration, f float64) time.Duration {
	return time.Duration(float64(d) * (1 - f + 2*f*r.Float64()))
}
