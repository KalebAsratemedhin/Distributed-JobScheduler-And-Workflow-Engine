package outbox

import "github.com/prometheus/client_golang/prometheus"

// Metrics are the relay's Prometheus metrics. The label "type" is the
// event type (a handful of constants in package store).
type Metrics struct {
	delivered *prometheus.CounterVec // outbox_events_delivered_total{type}
	failed    *prometheus.CounterVec // outbox_delivery_failures_total{type}
}

// NewMetrics creates the relay metrics and registers them with reg. A nil
// reg creates them unregistered.
func NewMetrics(reg prometheus.Registerer) *Metrics {
	m := &Metrics{
		delivered: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "outbox_events_delivered_total", Help: "Outbox events the webhook accepted.",
		}, []string{"type"}),
		failed: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "outbox_delivery_failures_total", Help: "Outbox delivery attempts that failed and were rescheduled with backoff.",
		}, []string{"type"}),
	}
	if reg != nil {
		reg.MustRegister(m.delivered, m.failed)
	}
	return m
}
