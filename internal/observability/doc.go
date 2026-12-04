// Package observability holds what every binary shares for logs and
// metrics (design-plan §4.17):
//
//   - NewLogger: a JSON slog logger tagged with the process's component and
//     node ID. Correlation fields (run_id, task_id, attempt_id, worker_id,
//     epoch) are added with logger.With by the code that knows them, so one
//     grep for a task_id follows that task across every container.
//   - NewRegistry and Serve: a Prometheus registry and the /metrics server.
//   - QueueCollector: cluster-wide gauges read from Postgres at scrape time.
//
// Metrics of a component live next to it (worker.NewMetrics,
// scheduler.NewMetrics, ...), so each binary exports only its own. Labels
// are always low-cardinality: task type, status, reason. Never run or task
// IDs: those go in logs.
package observability
