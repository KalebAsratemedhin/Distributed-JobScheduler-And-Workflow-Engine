// Package api is the HTTP API: create workflow definitions, start runs, and
// read run status.
//
//	POST /workflows                 create a definition (next version of its name)
//	POST /workflows/{name}/runs     start a run of the latest version
//	GET  /runs/{id}                 run, tasks, edges and every attempt (the DAG view)
//	GET  /runs?state=&limit=&cursor= runs, newest first, keyset-paginated
//	GET  /cluster                   leader + epoch, live nodes, queue depth
//	POST /tasks/{id}/retry          re-drive a FAILED task (T10)
//	GET  /healthz                   200 if the database answers, else 503
//	GET  /metrics                   Prometheus metrics (when Options.Registry is set)
//	GET  /ui/                       the dashboard (when Options.UI is set; / redirects here)
//	*    /demo/...                  proxied to the demo control service (when Options.DemoURL is set)
//
// Every error has the same shape:
//
//	{"error": {"code": "invalid_workflow", "message": "...", "details": [...]}}
//
// code is stable and meant for programs; message is for people; details is
// present only where there is something structured to show (the list of
// validation problems for an invalid workflow).
//
// Runs accept an Idempotency-Key header (T1): retrying a request with the
// same key returns the original run (200) instead of creating a second one
// (201). Reusing a key for a different request is 409.
package api
