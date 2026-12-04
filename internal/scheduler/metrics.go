package scheduler

import (
	"errors"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/store"
)

// Metrics are the scheduler's Prometheus metrics (design-plan §4.17).
// Every replica exports them; is_leader tells which one leads, and
// sum(is_leader) > 1 would be a split brain worth alerting on.
type Metrics struct {
	isLeader      prometheus.Gauge       // is_leader
	epoch         prometheus.Gauge       // leader_epoch
	leaderChanges prometheus.Counter     // leader_changes_total
	termsEnded    *prometheus.CounterVec // leadership_terms_ended_total{reason}
	reaped        *prometheus.CounterVec // tasks_reaped_total{reason}
	leaseExpired  prometheus.Counter     // lease_expirations_total
	fencedOut     prometheus.Counter     // zombie_writes_rejected_total{kind="leader_epoch"}
	fires         prometheus.Counter     // schedule_fires_total
	firesSkipped  prometheus.Counter     // schedule_fires_skipped_total
	fireDupes     prometheus.Counter     // schedule_fire_duplicates_total
}

// NewMetrics creates the scheduler metrics and registers them with reg. A
// nil reg creates them unregistered.
func NewMetrics(reg prometheus.Registerer) *Metrics {
	m := &Metrics{
		isLeader: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "is_leader", Help: "1 while this scheduler believes it holds the leadership lease, else 0.",
		}),
		epoch: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "leader_epoch", Help: "Epoch (fencing token) of this scheduler's current term; 0 when standby.",
		}),
		leaderChanges: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "leader_changes_total", Help: "Leadership terms this scheduler has won.",
		}),
		termsEnded: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "leadership_terms_ended_total",
			Help: "Terms this scheduler lost, by reason: lost (another node took over), expired (no renewal for a lease), resigned (shutdown).",
		}, []string{"reason"}),
		reaped: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "tasks_reaped_total", Help: "Tasks the reaper took back, by reason (lease_expired: T7, timed_out: T8).",
		}, []string{"reason"}),
		leaseExpired: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "lease_expirations_total", Help: "Task leases found expired by the reaper (T7): a direct signal of worker crashes or pauses.",
		}),
		fencedOut: prometheus.NewCounter(prometheus.CounterOpts{
			Name:        "zombie_writes_rejected_total",
			Help:        "Writes rejected because the writer no longer owned the row: a task attempt's report (kind=task_attempt) or a stale leader's fenced transaction (kind=leader_epoch).",
			ConstLabels: prometheus.Labels{"kind": "leader_epoch"},
		}),
		fires: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "schedule_fires_total", Help: "Runs started by cron schedules.",
		}),
		firesSkipped: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "schedule_fires_skipped_total", Help: "Missed fire times dropped by a schedule's catch-up policy.",
		}),
		fireDupes: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "schedule_fire_duplicates_total", Help: "Fire times the schedule_fires primary key rejected as already fired. Should stay 0.",
		}),
	}
	if reg != nil {
		reg.MustRegister(m.isLeader, m.epoch, m.leaderChanges, m.termsEnded, m.reaped, m.leaseExpired,
			m.fencedOut, m.fires, m.firesSkipped, m.fireDupes)
	}
	return m
}

func (m *Metrics) elected(epoch int64) {
	m.leaderChanges.Inc()
	m.isLeader.Set(1)
	m.epoch.Set(float64(epoch))
}

func (m *Metrics) termEnded(cause error) {
	m.isLeader.Set(0)
	m.epoch.Set(0)
	reason := "other"
	switch {
	case errors.Is(cause, ErrLeadershipLost):
		reason = "lost"
	case errors.Is(cause, ErrLeaseExpired):
		reason = "expired"
	case errors.Is(cause, ErrResigned):
		reason = "resigned"
	}
	m.termsEnded.WithLabelValues(reason).Inc()
}

func (m *Metrics) reapedTask(r store.Reaped) {
	m.reaped.WithLabelValues(string(r.Reason)).Inc()
	if r.Reason == store.ReapLeaseExpired {
		m.leaseExpired.Inc()
	}
}

// fenceError counts err if it is a fenced-out write (ErrNotLeader).
func (m *Metrics) fenceError(err error) {
	if errors.Is(err, store.ErrNotLeader) {
		m.fencedOut.Inc()
	}
}

func (m *Metrics) fired(res store.FireResult) {
	m.fires.Add(float64(len(res.Fired)))
	m.firesSkipped.Add(float64(res.Skipped))
	m.fireDupes.Add(float64(res.Duplicates))
}
