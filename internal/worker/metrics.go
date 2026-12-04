package worker

import (
	"github.com/prometheus/client_golang/prometheus"

	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/observability"
)

// Attempt outcomes, the status label of task_duration_seconds.
const (
	statusSucceeded    = "succeeded"     // T4 committed
	statusFailed       = "failed"        // T6: FAILED, no retry
	statusRetry        = "retry"         // T5: RETRY_WAIT
	statusReleased     = "released"      // T9: given back on shutdown
	statusLeaseLost    = "lease_lost"    // abandoned: the lease was lost
	statusRejected     = "rejected"      // report rejected: a zombie write
	statusReportFailed = "report_failed" // report never got through (DB down)
)

// Metrics are the worker's Prometheus metrics (design-plan §4.17). The
// label "type" is the task type: bounded by the registry, so safe as a
// label. Per-process values (in flight, capacity) are told apart by the
// scrape's instance label.
type Metrics struct {
	claimed    *prometheus.CounterVec   // tasks_claimed_total{type}
	completed  *prometheus.CounterVec   // tasks_completed_total{type,status}: terminal outcomes
	retries    *prometheus.CounterVec   // task_retries_total{type}
	duration   *prometheus.HistogramVec // task_duration_seconds{type,status}
	queueWait  *prometheus.HistogramVec // task_queue_wait_seconds{type}
	leasesLost prometheus.Counter       // worker_leases_lost_total
	zombie     prometheus.Counter       // zombie_writes_rejected_total{kind="task_attempt"}
	hbFailures prometheus.Counter       // worker_heartbeat_failures_total
	inFlight   prometheus.Gauge         // worker_tasks_in_flight
	capacity   prometheus.Gauge         // worker_capacity
}

// NewMetrics creates the worker metrics and registers them with reg. A nil
// reg creates them unregistered (tests, or a caller that doesn't export).
func NewMetrics(reg prometheus.Registerer) *Metrics {
	m := &Metrics{
		claimed: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "tasks_claimed_total", Help: "Tasks claimed by this worker (T2).",
		}, []string{"type"}),
		completed: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "tasks_completed_total",
			Help: "Attempts that ended their task: status succeeded (T4) or failed (T6, no retry left or permanent error).",
		}, []string{"type", "status"}),
		retries: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "task_retries_total", Help: "Failed attempts that put their task in RETRY_WAIT (T5).",
		}, []string{"type"}),
		duration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "task_duration_seconds", Help: "Handler run time per attempt, by how the attempt ended.",
			Buckets: observability.DurationBuckets,
		}, []string{"type", "status"}),
		queueWait: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "task_queue_wait_seconds",
			Help:    "Time a task was claimable before a worker claimed it (database clock).",
			Buckets: observability.DurationBuckets,
		}, []string{"type"}),
		leasesLost: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "worker_leases_lost_total",
			Help: "Tasks cancelled because this worker lost their lease (heartbeat rejected, or none succeeded for a lease: D9).",
		}),
		zombie: prometheus.NewCounter(prometheus.CounterOpts{
			Name:        "zombie_writes_rejected_total",
			Help:        "Writes rejected because the writer no longer owned the row: a task attempt's report (kind=task_attempt) or a stale leader's fenced transaction (kind=leader_epoch).",
			ConstLabels: prometheus.Labels{"kind": "task_attempt"},
		}),
		hbFailures: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "worker_heartbeat_failures_total", Help: "Heartbeat statements that failed (database errors).",
		}),
		inFlight: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "worker_tasks_in_flight", Help: "Tasks this worker holds right now, from claim to result report.",
		}),
		capacity: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "worker_capacity", Help: "This worker's concurrency limit.",
		}),
	}
	if reg != nil {
		reg.MustRegister(m.claimed, m.completed, m.retries, m.duration, m.queueWait,
			m.leasesLost, m.zombie, m.hbFailures, m.inFlight, m.capacity)
	}
	return m
}

// attemptEnded records how one attempt ended.
func (m *Metrics) attemptEnded(typ, status string, elapsedSeconds float64) {
	m.duration.WithLabelValues(typ, status).Observe(elapsedSeconds)
	switch status {
	case statusSucceeded, statusFailed:
		m.completed.WithLabelValues(typ, status).Inc()
	case statusRetry:
		m.retries.WithLabelValues(typ).Inc()
	}
}
