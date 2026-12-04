package worker

import (
	"log/slog"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

// The executor's Prometheus metrics follow its outcomes: claims and
// in-flight per task, terminal outcomes by status, zombie writes.
func TestExecutorMetrics(t *testing.T) {
	reg := prometheus.NewRegistry()
	m := NewMetrics(reg)
	f := newFakeStore(2, claimed("ok", "echo", ""), claimed("bad", "plain_error", ""))
	e := New(f, testRegistry(), Config{
		WorkerID: "w1", Concurrency: 2, Lease: time.Minute, PollInterval: 5 * time.Millisecond, Metrics: m,
	}, slog.New(slog.DiscardHandler))
	runUntilReported(t, e, f)

	if got := testutil.ToFloat64(m.claimed.WithLabelValues("echo")); got != 1 {
		t.Errorf("tasks_claimed_total{echo} = %v, want 1", got)
	}
	if got := testutil.ToFloat64(m.completed.WithLabelValues("echo", statusSucceeded)); got != 1 {
		t.Errorf("tasks_completed_total{echo,succeeded} = %v, want 1", got)
	}
	// The fake's Fail always answers FAILED.
	if got := testutil.ToFloat64(m.completed.WithLabelValues("plain_error", statusFailed)); got != 1 {
		t.Errorf("tasks_completed_total{plain_error,failed} = %v, want 1", got)
	}
	if got := testutil.ToFloat64(m.inFlight); got != 0 {
		t.Errorf("worker_tasks_in_flight = %v after drain, want 0", got)
	}
	if got := testutil.ToFloat64(m.capacity); got != 2 {
		t.Errorf("worker_capacity = %v, want 2", got)
	}
	if n := testutil.CollectAndCount(m.duration); n != 2 {
		t.Errorf("task_duration_seconds series = %d, want 2", n)
	}
}

func TestExecutorMetricsCountZombieWrites(t *testing.T) {
	m := NewMetrics(nil)
	f := newFakeStore(1, claimed("a", "echo", ""))
	f.lost = true
	e := New(f, testRegistry(), Config{
		WorkerID: "w1", Concurrency: 1, Lease: time.Minute, PollInterval: 5 * time.Millisecond, Metrics: m,
	}, slog.New(slog.DiscardHandler))
	runUntilReported(t, e, f)
	if got := testutil.ToFloat64(m.zombie); got != 1 {
		t.Errorf("zombie_writes_rejected_total = %v, want 1", got)
	}
	if n := testutil.CollectAndCount(m.duration); n != 1 {
		t.Errorf("duration series = %d, want 1 (status=rejected)", n)
	}
}
