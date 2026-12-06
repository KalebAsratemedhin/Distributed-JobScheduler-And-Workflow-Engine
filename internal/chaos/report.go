package chaos

import (
	"fmt"
	"io"
	"sort"
	"strings"
	"time"
)

// Report is everything a chaos run produced.
type Report struct {
	Seed     uint64        `json:"seed"`
	Session  string        `json:"session"`
	Started  time.Time     `json:"started"`
	Duration time.Duration `json:"duration_ns"`

	Submit       SubmitStats    `json:"submit"`
	ScheduleRuns int            `json:"schedule_runs"`
	RunStates    map[string]int `json:"run_states"`

	Faults        map[Kind]int `json:"faults"`
	FaultsSkipped int          `json:"faults_skipped"` // no eligible target at that moment
	FaultErrors   int          `json:"fault_errors"`
	FaultLog      []Event      `json:"fault_log"`
	LeaderEpochs  []int64      `json:"leader_epochs_seen"`

	QuiesceTimedOut bool `json:"quiesce_timed_out"`

	Results []Result `json:"results"`
}

// Failed reports whether any invariant failed. Skipped checks are not
// failures, but they are printed.
func (r *Report) Failed() bool {
	for _, res := range r.Results {
		if res.Status == Fail {
			return true
		}
	}
	return false
}

// Print writes the human-readable summary.
func (r *Report) Print(w io.Writer) {
	line := strings.Repeat("─", 72)
	fmt.Fprintln(w, line)
	fmt.Fprintf(w, "CHAOS REPORT   seed=%d   session=%s\n", r.Seed, r.Session)
	fmt.Fprintln(w, line)
	fmt.Fprintf(w, "duration        %s (started %s)\n", r.Duration.Round(time.Second), r.Started.Format(time.RFC3339))
	fmt.Fprintf(w, "runs submitted  %d (replayed %d, retried requests %d, unconfirmed %d)\n",
		r.Submit.Submitted, r.Submit.Replays, r.Submit.Retries, r.Submit.Errors)
	fmt.Fprintf(w, "schedule runs   %d\n", r.ScheduleRuns)
	fmt.Fprintf(w, "run states      %s\n", formatCounts(r.RunStates))

	total := 0
	faults := map[string]int{}
	for k, v := range r.Faults {
		faults[string(k)] = v
		total += v
	}
	fmt.Fprintf(w, "faults          %d injected: %s\n", total, formatCounts(faults))
	fmt.Fprintf(w, "                %d skipped (no eligible target), %d docker errors\n", r.FaultsSkipped, r.FaultErrors)
	if n := len(r.LeaderEpochs); n > 0 {
		fmt.Fprintf(w, "leader epochs   %d seen (%d..%d)\n", n, r.LeaderEpochs[0], r.LeaderEpochs[n-1])
	}
	if r.QuiesceTimedOut {
		fmt.Fprintln(w, "quiescence      TIMED OUT: work was still outstanding when checks ran")
	}

	fmt.Fprintln(w, line)
	pass, fail, skip := 0, 0, 0
	for _, res := range r.Results {
		fmt.Fprintf(w, "%-4s  %-26s %s\n", res.Status, res.Invariant, res.Check)
		if res.Detail != "" {
			fmt.Fprintf(w, "        %s\n", res.Detail)
		}
		if res.Violations > 0 {
			fmt.Fprintf(w, "        %d violation(s), e.g.:\n", res.Violations)
			for _, s := range res.Samples {
				fmt.Fprintf(w, "          - %s\n", s)
			}
		}
		switch res.Status {
		case Pass:
			pass++
		case Fail:
			fail++
		default:
			skip++
		}
	}
	fmt.Fprintln(w, line)
	verdict := "ALL INVARIANTS HOLD"
	if fail > 0 {
		verdict = "INVARIANTS VIOLATED"
	}
	fmt.Fprintf(w, "%s   pass=%d fail=%d skip=%d   (replay: -seed %d)\n", verdict, pass, fail, skip, r.Seed)
	fmt.Fprintln(w, line)
}

func formatCounts(m map[string]int) string {
	if len(m) == 0 {
		return "-"
	}
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([]string, len(keys))
	for i, k := range keys {
		parts[i] = fmt.Sprintf("%s=%d", k, m[k])
	}
	return strings.Join(parts, " ")
}
