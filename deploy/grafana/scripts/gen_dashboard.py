#!/usr/bin/env python3
"""Generates deploy/grafana/dashboards/engine.json.

The dashboard JSON is long and repetitive; this keeps the panel list
readable. Run it after changing a panel and commit both files:

    python3 deploy/grafana/scripts/gen_dashboard.py
"""
import json
import pathlib

DS = {"type": "prometheus", "uid": "prometheus"}
panels = []
y = 0


def target(expr, legend="", ref="A"):
    return {"datasource": DS, "expr": expr, "legendFormat": legend, "refId": ref}


def add(panel, w, h, x):
    panel["id"] = len(panels) + 1
    panel["gridPos"] = {"x": x, "y": y, "w": w, "h": h}
    panel["datasource"] = DS
    panels.append(panel)


def row(title):
    global y
    panels.append({"type": "row", "title": title, "id": len(panels) + 1, "collapsed": False,
                   "gridPos": {"x": 0, "y": y, "w": 24, "h": 1}, "panels": []})
    y += 1


def stat(title, expr, desc, x, w=4, unit="none", thresholds=None):
    steps = thresholds or [{"color": "blue", "value": None}]
    add({"type": "stat", "title": title, "description": desc, "targets": [target(expr)],
         "options": {"reduceOptions": {"calcs": ["lastNotNull"]}, "colorMode": "background",
                     "graphMode": "area", "textMode": "value"},
         "fieldConfig": {"defaults": {"unit": unit, "thresholds": {"mode": "absolute", "steps": steps}},
                         "overrides": []}}, w, 4, x)


def ts(title, targets, desc, x, w=12, h=8, unit="none", stack=False):
    add({"type": "timeseries", "title": title, "description": desc,
         "targets": [target(e, l, chr(65 + i)) for i, (e, l) in enumerate(targets)],
         "options": {"legend": {"displayMode": "list", "placement": "bottom"},
                     "tooltip": {"mode": "multi", "sort": "desc"}},
         "fieldConfig": {"defaults": {"unit": unit, "custom": {
             "lineWidth": 2, "fillOpacity": 25 if stack else 8, "showPoints": "never",
             "stacking": {"mode": "normal" if stack else "none", "group": "A"}}},
             "overrides": []}}, w, h, x)


def quantiles(metric, by=""):
    grp = f"le{', ' + by if by else ''}"
    return [(f"histogram_quantile({q}, sum by ({grp}) (rate({metric}_bucket[1m])))",
             f"p{int(q * 100)}" + (f" {{{{{by}}}}}" if by else "")) for q in (0.5, 0.95, 0.99)]


row("Cluster at a glance")
stat("Leader epoch", "max(leader_epoch)", "Fencing token of the current term. Goes up by one on every failover.", 0)
stat("Schedulers leading", "sum(is_leader)",
     "Schedulers that believe they lead. 1 is healthy; 0 is a failover in progress; above 1 only "
     "while a paused ex-leader hasn't noticed yet (fencing keeps it harmless).", 4,
     thresholds=[{"color": "red", "value": None}, {"color": "green", "value": 1}, {"color": "orange", "value": 2}])
stat("Workers up", 'count(up{job="worker"} == 1) or vector(0)', "Worker processes Prometheus can scrape.", 8,
     thresholds=[{"color": "red", "value": None}, {"color": "green", "value": 1}])
stat("Claimable now", "queue_claimable_tasks", "Tasks a worker could claim right now.", 12)
stat("Zombie writes rejected", "sum(zombie_writes_rejected_total) or vector(0)",
     "Writes refused because the writer no longer owned the row (a reaped task's late report, or a "
     "stale leader's fenced transaction). Each one is a duplicate the system prevented. Counted since "
     "each process started.", 16, thresholds=[{"color": "green", "value": None}, {"color": "orange", "value": 1}])
stat("Outbox undelivered", "outbox_pending_events", "Outbox events not yet accepted by the webhook.", 20)
y += 4

row("Queue & throughput")
ts("Queue depth by state", [("queue_depth", "{{state}}")],
   "Open tasks per state, read from Postgres on each scrape.", 0, stack=True)
ts("Task outcomes / s", [
    ("sum by (status) (rate(tasks_completed_total[1m]))", "{{status}}"),
    ("sum(rate(task_retries_total[1m]))", "retry"),
    ("sum(rate(tasks_claimed_total[1m]))", "claimed"),
], "Claims, final outcomes (succeeded/failed) and retries, across all workers.", 12, unit="ops")
y += 8

row("Latency")
ts("Task duration", quantiles("task_duration_seconds"), "Handler run time per attempt, all task types.", 0, unit="s")
ts("Queue wait", quantiles("task_queue_wait_seconds"),
   "Time from claimable (created, promoted, retry due, released) to claimed, by the database clock. "
   "Rising p99 with flat throughput means workers are saturated.", 12, unit="s")
y += 8

row("Failures & recovery")
ts("Recovery events / s", [
    ("sum(rate(lease_expirations_total[1m]))", "lease expired (reaper, T7)"),
    ('sum(rate(tasks_reaped_total{reason="timed_out"}[1m]))', "timeout backstop (T8)"),
    ("sum(rate(worker_leases_lost_total[1m]))", "lease lost (worker side)"),
    ("sum(rate(worker_heartbeat_failures_total[1m]))", "heartbeat failures"),
], "Signals of crashed, paused or partitioned workers.", 0, unit="ops")
ts("Zombie writes rejected / s", [("sum by (kind) (rate(zombie_writes_rejected_total[1m]))", "{{kind}}")],
   "task_attempt: a worker reported a result for a task it no longer owned. leader_epoch: a fenced "
   "leader transaction found its term over.", 12, unit="ops")
y += 8

row("Leadership")
ts("is_leader by scheduler", [('is_leader', "{{instance}}")],
   "One line per scheduler replica; exactly one should be at 1.", 0)
ts("Leadership changes", [
    ("sum(increase(leader_changes_total[1m]))", "terms won"),
    ("sum by (reason) (increase(leadership_terms_ended_total[1m]))", "ended: {{reason}}"),
], "Terms won and how terms ended (lost to a takeover, expired locally, resigned on shutdown).", 12)
y += 8

row("Workers & delivery")
ts("Tasks in flight by worker", [("worker_tasks_in_flight", "{{instance}}"), ("sum(worker_capacity)", "total capacity")],
   "In-flight tasks per worker process against the cluster's total concurrency.", 0, w=8)
ts("Outbox delivery / s", [
    ("sum by (type) (rate(outbox_events_delivered_total[1m]))", "delivered {{type}}"),
    ("sum(rate(outbox_delivery_failures_total[1m]))", "failed (will retry)"),
], "Webhook deliveries by the leader's relay.", 8, w=8, unit="ops")
ts("API requests / s", [("sum by (route) (rate(http_requests_total[1m]))", "{{route}}")],
   "Requests by route pattern.", 16, w=8, unit="reqps")
y += 8

dashboard = {
    "uid": "workflow-engine",
    "title": "Workflow Engine",
    "tags": ["workflow-engine"],
    "timezone": "browser",
    "schemaVersion": 39,
    "version": 1,
    "editable": True,
    "graphTooltip": 1,
    "refresh": "5s",
    "time": {"from": "now-15m", "to": "now"},
    "templating": {"list": []},
    "annotations": {"list": []},
    "panels": panels,
}

out = pathlib.Path(__file__).resolve().parents[1] / "dashboards" / "engine.json"
out.write_text(json.dumps(dashboard, indent=2) + "\n")
print(f"wrote {out}")
