
## 1. The Pitch

> A workflow engine where users define workflows as DAGs of steps. The engine runs them across a cluster of workers, survives node crashes mid-run, retries failures with backoff, and guarantees each step's side effects happen **effectively once**.

Think "mini Temporal / mini Airflow." The goal isn't feature parity. The goal is to show you understand **consensus, idempotency, failure modes, and observability**, the topics senior interviewers probe.

---

## 2. Feature Scope

### Core (must have)
- Define workflows as DAGs (JSON/YAML, or a Go SDK).
- Submit workflow runs through an HTTP API.
- Distributed workers that claim and execute tasks.
- Task leases + heartbeats, so a crashed worker's task gets recovered.
- Retries with exponential backoff + jitter, max attempts, dead-lettering.
- A leader-elected scheduler (3 replicas, one active) with fencing.
- Cron-style recurring schedules that never double-fire across failovers.
- Idempotency keys for task side effects ("effectively-once").
- Transactional outbox for events emitted by the engine.
- Observability: structured logs, Prometheus metrics, optionally traces.
- A dashboard: runs list, DAG view, per-task attempt history.
- A chaos test harness with an automated invariant checker.

### Stretch (pick at most one or two)
- Temporal-style deterministic replay (code-defined workflows).
- Your own Raft implementation in place of Postgres-based election.
- Priority queues / per-tenant rate limiting / fair scheduling.
- Benchmarks: throughput vs. number of workers, with graphs.
- Workflow cancellation and pause/resume.

### Explicitly out of scope
- Multi-region deployment.
- Authentication and multi-tenancy security.
- Arbitrary user code sandboxing (tasks are Go functions registered in the worker).

---

## 3. System Architecture

```
                 ┌──────────────┐
   User / CLI ──▶│  API Server  │──── submit workflow, query status
                 └──────┬───────┘
                        │
                 ┌──────▼───────┐        ┌────────────────────┐
                 │  PostgreSQL  │◀──────▶│ Scheduler (x3)     │
                 │ (source of   │        │ 1 leader, 2 standby│
                 │   truth)     │        │ lease + fencing    │
                 └──────▲───────┘        └────────────────────┘
                        │  claim (lease), heartbeat, report result
          ┌─────────────┼─────────────┐
     ┌────┴───┐    ┌────┴───┐    ┌────┴───┐
     │Worker 1│    │Worker 2│    │Worker N│
     └────────┘    └────────┘    └────────┘

     Dashboard ──────────── reads state + metrics
     Prometheus + Grafana ── metrics
     Chaos runner ────────── kills/pauses containers, checks invariants
```

| Component | Responsibility | Stateful? |
|---|---|---|
| **API server** | Validate + store workflow definitions, create runs, serve status | No |
| **PostgreSQL** | The single source of truth. If it isn't committed here, it didn't happen. | Yes |
| **Scheduler** | (Leader only) promote ready tasks, fire cron schedules, reap expired leases, handle retries | No (state lives in DB) |
| **Worker** | Claim tasks, execute, heartbeat, report results | No |
| **Dashboard** | Visualize runs, DAGs, attempts | No |
| **Chaos runner** | Inject failures, then verify invariants | No |

**Key design principle:** every process except Postgres is **stateless and disposable**. Any of them can be killed at any instant, and the system must converge to a correct state. Every later decision follows from this rule.

---