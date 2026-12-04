package observability

import (
	"context"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/store"
)

// QueueSource is the part of *store.Store the queue collector reads.
type QueueSource interface {
	GetQueueDepth(ctx context.Context) (store.QueueDepth, error)
}

var _ QueueSource = (*store.Store)(nil)

// QueueCollector exports cluster-wide queue gauges, read from Postgres at
// scrape time:
//
//	queue_depth{state}               open tasks per state
//	queue_claimable_tasks            tasks a worker could claim right now
//	queue_oldest_claimable_seconds   wait of the longest-waiting claimable task
//	outbox_pending_events            outbox events not yet delivered
//
// They describe the whole cluster, not this process, so exactly one
// process should export them (the API: it runs as a single replica). If
// every worker did, a sum() in Grafana would count each task N times.
type QueueCollector struct {
	src     QueueSource
	timeout time.Duration

	depth, claimable, oldest, outbox *prometheus.Desc
}

// NewQueueCollector returns a QueueCollector reading from src.
func NewQueueCollector(src QueueSource) *QueueCollector {
	return &QueueCollector{
		src:     src,
		timeout: 3 * time.Second,
		depth: prometheus.NewDesc("queue_depth",
			"Open tasks by state (PENDING, RUNNABLE, RUNNING, RETRY_WAIT).", []string{"state"}, nil),
		claimable: prometheus.NewDesc("queue_claimable_tasks",
			"Tasks a worker could claim right now: RUNNABLE, or RETRY_WAIT past their backoff.", nil, nil),
		oldest: prometheus.NewDesc("queue_oldest_claimable_seconds",
			"How long the longest-waiting claimable task has been waiting.", nil, nil),
		outbox: prometheus.NewDesc("outbox_pending_events",
			"Outbox events not yet delivered to the webhook.", nil, nil),
	}
}

// Describe implements prometheus.Collector.
func (c *QueueCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- c.depth
	ch <- c.claimable
	ch <- c.oldest
	ch <- c.outbox
}

// Collect implements prometheus.Collector. On a database error it reports
// the error (the scrape still returns the other metrics) instead of
// exporting zeros, which would look like an empty queue.
func (c *QueueCollector) Collect(ch chan<- prometheus.Metric) {
	ctx, cancel := context.WithTimeout(context.Background(), c.timeout)
	defer cancel()
	q, err := c.src.GetQueueDepth(ctx)
	if err != nil {
		ch <- prometheus.NewInvalidMetric(c.depth, err)
		return
	}
	for st, n := range q.ByState {
		ch <- prometheus.MustNewConstMetric(c.depth, prometheus.GaugeValue, float64(n), string(st))
	}
	ch <- prometheus.MustNewConstMetric(c.claimable, prometheus.GaugeValue, float64(q.Claimable))
	ch <- prometheus.MustNewConstMetric(c.oldest, prometheus.GaugeValue, q.OldestClaimable.Seconds())
	ch <- prometheus.MustNewConstMetric(c.outbox, prometheus.GaugeValue, float64(q.OutboxPending))
}
