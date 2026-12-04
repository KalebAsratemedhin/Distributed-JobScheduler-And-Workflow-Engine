// Dashboard for the workflow engine. Plain JavaScript, no build step: it
// polls the JSON API and re-renders. Pages (hash routes):
//
//   #/runs[?state=FAILED]        runs list, filtered by state
//   #/run/<id>[?task=<name>]     run detail: DAG, timeline, selected task
//   #/cluster                    leader, nodes, queue depth
//   #/demo                       demo mode: scenarios, containers, ledger
//
// Demo mode (the "Demo" switch in the header) adds fault-injection
// controls: kill/stop/pause worker and scheduler containers, search logs
// by task ID, watch the ledger. They go through /demo/, which the API
// proxies to the demo control service started by `make demo`.
//
// Every page has a static skeleton (built once per route, so a <select>
// the user is using isn't replaced under them) and a refresh() that fills
// in the data, called on every poll.
"use strict";

const POLL_MS = 1500;

const STATE_COLORS = {
  PENDING: "#94a3b8", RUNNABLE: "#3b82f6", RUNNING: "#f59e0b", RETRY_WAIT: "#a855f7",
  SUCCEEDED: "#16a34a", FAILED: "#dc2626", SKIPPED: "#cbd5e1",
  // attempt states
  LEASE_EXPIRED: "#ea580c", RELEASED: "#64748b",
};
const TASK_STATES = ["SUCCEEDED", "RUNNING", "RUNNABLE", "RETRY_WAIT", "PENDING", "FAILED", "SKIPPED"];
const LIGHT_STATES = new Set(["SKIPPED"]);

// ---------- helpers ----------

const $ = (sel, root = document) => root.querySelector(sel);

function esc(v) {
  return String(v ?? "").replace(/[&<>"']/g, c =>
    ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
}

async function api(path, opts = {}) {
  const res = await fetch(path, { headers: { Accept: "application/json" }, ...opts });
  const body = await res.json().catch(() => ({}));
  if (!res.ok) {
    const e = new Error(body?.error?.message || `${res.status} ${res.statusText}`);
    e.code = body?.error?.code;
    e.status = res.status;
    throw e;
  }
  return body;
}

function fmtDuration(ms) {
  if (ms == null || isNaN(ms)) return "";
  if (ms < 1000) return `${Math.max(0, Math.round(ms))}ms`;
  const s = ms / 1000;
  if (s < 60) return `${s.toFixed(s < 10 ? 1 : 0)}s`;
  const m = Math.floor(s / 60), rs = Math.round(s % 60);
  if (m < 60) return `${m}m ${rs}s`;
  return `${Math.floor(m / 60)}h ${m % 60}m`;
}

function fmtTime(iso) {
  if (!iso) return "";
  const d = new Date(iso);
  return d.toLocaleTimeString([], { hour12: false }) + (sameDay(d) ? "" : " " + d.toLocaleDateString());
}
const sameDay = d => d.toDateString() === new Date().toDateString();
const shortId = id => String(id).slice(0, 8);
const badge = (state, text) => `<span class="badge ${esc(state)}">${esc(text ?? state)}</span>`;

function parseHash() {
  const h = location.hash.replace(/^#\/?/, "");
  const [path, query] = h.split("?");
  const parts = path.split("/").filter(Boolean);
  return { parts, params: new URLSearchParams(query || "") };
}

function setHashParams(base, params) {
  const q = params.toString();
  location.hash = base + (q ? "?" + q : "");
}

// ---------- demo mode ----------

// /ui/?demo=1 switches demo mode on (and ?demo=0 off), so a link can open
// the dashboard ready for a demo. The choice is remembered.
{
  const q = new URLSearchParams(location.search).get("demo");
  if (q === "1" || q === "0") localStorage.setItem("demo", q);
}

const demo = {
  on: localStorage.getItem("demo") === "1",
  containers: [], // from GET /demo/containers
  error: null,    // why the demo service can't be used, if it can't
};

// refreshDemo reloads the container list; pages call it before rendering.
async function refreshDemo() {
  if (!demo.on) return;
  try {
    demo.containers = await api("/demo/containers");
    demo.error = null;
  } catch (e) {
    demo.containers = [];
    demo.error = e;
  }
}

// A node ID is "<hostname>-<random>", and a container's hostname is its
// 12-character short ID.
function containerFor(nodeId) {
  if (!nodeId) return null;
  const host = String(nodeId).split("-")[0];
  return demo.containers.find(c => c.id === host) || null;
}

const ACTIONS = {
  running: [["kill", "Kill", "danger", "SIGKILL: dies instantly, no cleanup"],
            ["stop", "Stop", "", "SIGTERM: graceful shutdown (drains tasks, resigns leadership)"],
            ["pause", "Pause", "warn", "Freeze the process (like a long GC pause): it can't notice anything"]],
  paused: [["unpause", "Unpause", "primary", "Resume the frozen process"]],
  exited: [["start", "Start", "primary", "Start the container again"]],
  created: [["start", "Start", "primary", "Start the container"]],
  dead: [["start", "Start", "primary", "Start the container again"]],
};

// controls renders a container's state and the actions that make sense in
// it. Clicks are handled by the delegated listener below.
function controls(c) {
  if (!c) return "";
  const buttons = (ACTIONS[c.state] || []).map(([a, label, cls, tip]) =>
    `<button class="${cls}" title="${esc(tip)}" data-demo-action="${a}" data-container="${esc(c.name)}">${label}</button>`).join("");
  return `<span class="ctl">${badge(c.state)} ${buttons}</span>`;
}

function demoUnavailable() {
  if (!demo.error) return "";
  const hint = demo.error.code === "demo_unavailable" || demo.error.code === "demo_disabled"
    ? "Start the cluster with <code>make demo</code> to enable the controls."
    : esc(demo.error.message);
  return `<p class="error">Demo controls unavailable. ${hint}</p>`;
}

function toast(msg, isErr = false) {
  const t = $("#toast");
  t.textContent = msg;
  t.className = isErr ? "err" : "";
  t.hidden = false;
  clearTimeout(toast.timer);
  toast.timer = setTimeout(() => { t.hidden = true; }, 4000);
}

document.addEventListener("click", async e => {
  const b = e.target.closest("[data-demo-action]");
  if (!b) return;
  e.preventDefault();
  e.stopPropagation();
  const { demoAction: action, container } = b.dataset;
  b.disabled = true;
  try {
    const r = await api(`/demo/containers/${encodeURIComponent(container)}/${action}`, { method: "POST" });
    toast(r.result === "stopping"
      ? `${container}: stopping gracefully (up to ~40s)…`
      : `${container}: ${action} done`);
  } catch (err) {
    toast(`${container}: ${action} failed: ${err.message}`, true);
  }
  tick();
});

// renderLogs draws the lines /demo/logs found, oldest first.
function renderLogs(result) {
  if (!result) return "";
  if (result.error) return `<p class="error">${esc(result.error)}</p>`;
  if (!result.lines.length) return `<p class="muted">No log lines mention it yet.</p>`;
  const keys = ["attempt", "reason", "epoch", "state", "elapsed", "run_state", "error"];
  return `<table class="logs"><tbody>${result.lines.map(l => {
    const extra = keys.filter(k => l.attrs[k] !== undefined && l.attrs[k] !== "")
      .map(k => `${k}=${String(l.attrs[k]).split("\n")[0].slice(0, 120)}`).join(" ");
    return `<tr class="${esc(l.level)}">
      <td class="mono">${esc((l.time || "").slice(11, 23))}</td>
      <td>${esc(l.component)}</td>
      <td class="mono" title="${esc(l.container)}">${esc((l.node_id || "").slice(0, 12))}</td>
      <td class="msg">${esc(l.msg)}</td>
      <td class="mono muted">${esc(extra)}</td></tr>`;
  }).join("")}</tbody></table>${result.truncated ? '<p class="muted">Showing the latest 300 lines.</p>' : ""}`;
}

async function fetchLogs(q) {
  try {
    return await api(`/demo/logs?q=${encodeURIComponent(q)}`);
  } catch (e) {
    return { error: e.message };
  }
}

// ---------- polling ----------

let current = null; // { refresh: async () => void }
let pollTimer = null;
let generation = 0;

async function tick() {
  const gen = generation;
  clearTimeout(pollTimer);
  if (!current) return;
  try {
    await current.refresh();
    $("#status-dot").className = "dot ok";
  } catch (e) {
    $("#status-dot").className = "dot err";
    console.error(e);
  }
  if (gen === generation && $("#live").checked) pollTimer = setTimeout(tick, POLL_MS);
}

function route() {
  generation++;
  const { parts, params } = parseHash();
  const view = $("#view");
  let page = parts[0] || "runs";
  if (page === "run" && parts[1]) current = runPage(view, parts[1], params);
  else if (page === "cluster") current = clusterPage(view);
  else if (page === "demo") current = demoPage(view);
  else { page = "runs"; current = runsPage(view, params); }
  document.querySelectorAll("header nav a").forEach(a =>
    a.classList.toggle("active", a.dataset.nav === (page === "run" ? "runs" : page)));
  tick();
}

window.addEventListener("hashchange", route);
$("#live").addEventListener("change", tick);
$("#demo-toggle").checked = demo.on;
$("#demo-nav").hidden = !demo.on;
$("#demo-toggle").addEventListener("change", e => {
  demo.on = e.target.checked;
  localStorage.setItem("demo", demo.on ? "1" : "0");
  $("#demo-nav").hidden = !demo.on;
  if (!demo.on && location.hash.startsWith("#/demo")) location.hash = "#/runs";
  else route();
});
// The first route() is at the end of the file, after every page and
// constant is defined.

// ---------- runs list ----------

function runsPage(view, params) {
  const state = (params.get("state") || "").toUpperCase();
  view.innerHTML = `
    <h1>Runs</h1>
    <div class="sub">Newest first. Click a run to see its DAG.</div>
    <div class="panel">
      <div class="toolbar">
        <label>State
          <select id="state-filter">
            ${["", "RUNNING", "SUCCEEDED", "FAILED"].map(s =>
              `<option value="${s}" ${s === state ? "selected" : ""}>${s || "All"}</option>`).join("")}
          </select>
        </label>
        <span id="runs-count" class="muted"></span>
      </div>
      <div id="runs-table"></div>
      <div class="toolbar" style="margin-top:12px"><button id="more" hidden>Load more</button></div>
    </div>`;

  $("#state-filter").addEventListener("change", e => {
    const p = new URLSearchParams();
    if (e.target.value) p.set("state", e.target.value);
    setHashParams("#/runs", p);
  });

  let runs = [];
  let next = null;

  async function fetchPage(limit, cursor) {
    const q = new URLSearchParams({ limit: String(limit) });
    if (state) q.set("state", state);
    if (cursor) q.set("cursor", cursor);
    return api("/runs?" + q);
  }

  $("#more").addEventListener("click", async () => {
    if (!next) return;
    const page = await fetchPage(50, next);
    runs = runs.concat(page.runs);
    next = page.next_cursor;
    render();
  });

  function render() {
    $("#runs-count").textContent = `${runs.length} shown`;
    $("#more").hidden = !next;
    if (!runs.length) {
      $("#runs-table").innerHTML = `<div class="empty">No runs${state ? " in state " + esc(state) : ""}.</div>`;
      return;
    }
    $("#runs-table").innerHTML = `
      <table>
        <thead><tr><th>Run</th><th>Workflow</th><th>State</th><th>Tasks</th><th>Created</th><th>Duration</th></tr></thead>
        <tbody>${runs.map(r => {
          const total = Object.values(r.task_counts).reduce((a, b) => a + b, 0);
          const end = r.finished_at ? new Date(r.finished_at) : new Date();
          return `<tr class="clickable" data-id="${esc(r.id)}">
            <td class="mono">${esc(shortId(r.id))}</td>
            <td>${esc(r.workflow.name)} <span class="muted">v${esc(r.workflow.version)}</span></td>
            <td>${badge(r.state)}</td>
            <td title="${esc(TASK_STATES.filter(s => r.task_counts[s]).map(s => `${s}: ${r.task_counts[s]}`).join(", "))}">
              ${countBar(r.task_counts, total)} <span class="muted">${(r.task_counts.SUCCEEDED || 0)}/${total}</span></td>
            <td>${esc(fmtTime(r.created_at))}</td>
            <td>${esc(fmtDuration(end - new Date(r.created_at)))}</td>
          </tr>`;
        }).join("")}</tbody>
      </table>`;
    view.querySelectorAll("tr[data-id]").forEach(tr =>
      tr.addEventListener("click", () => { location.hash = "#/run/" + tr.dataset.id; }));
  }

  return {
    // Re-read as many runs as are shown (at least one page), so pages the
    // user loaded stay up to date too.
    async refresh() {
      const page = await fetchPage(Math.min(200, Math.max(50, runs.length)));
      runs = page.runs;
      next = page.next_cursor;
      render();
    },
  };
}

function countBar(counts, total) {
  if (!total) return `<span class="countbar"></span>`;
  return `<span class="countbar" style="display:inline-flex;vertical-align:middle">${TASK_STATES
    .filter(s => counts[s])
    .map(s => `<span style="width:${(counts[s] / total) * 100}%;background:${STATE_COLORS[s]}"></span>`)
    .join("")}</span>`;
}

// ---------- run detail ----------

function runPage(view, runId, params) {
  let selected = params.get("task");
  let run = null;
  let flash = "";
  let logs = null;     // { taskId, result } while the task's logs are shown
  let ledgerRows = null;
  let ticks = 0;

  view.innerHTML = `
    <div class="sub"><a href="#/runs">&larr; Runs</a></div>
    <div id="run-head"></div>
    <div class="grid two">
      <div>
        <div class="panel"><h2>DAG</h2><div class="dag" id="dag"></div>${legend()}</div>
        <div class="panel"><h2>Attempt timeline</h2><div id="gantt"></div></div>
        <div class="panel" id="ledger-panel" hidden></div>
      </div>
      <div class="panel" id="task-panel"></div>
    </div>`;

  function select(name) {
    const p = new URLSearchParams();
    if (name) p.set("task", name);
    history.replaceState(null, "", `#/run/${runId}` + (name ? "?" + p : ""));
    selected = name;
    flash = "";
    render();
  }

  function render() {
    if (!run) return;
    const end = run.finished_at ? new Date(run.finished_at) : new Date(run.as_of);
    $("#run-head").innerHTML = `
      <h1>${esc(run.workflow.name)} <span class="muted">v${esc(run.workflow.version)}</span> ${badge(run.state)}</h1>
      <div class="sub mono">${esc(run.id)} &middot; created ${esc(fmtTime(run.created_at))}
        &middot; ${run.finished_at ? "took" : "running for"} ${esc(fmtDuration(end - new Date(run.created_at)))}
        ${run.idempotency_key ? `&middot; key ${esc(run.idempotency_key)}` : ""}</div>`;
    $("#dag").innerHTML = dagSvg(run.tasks, selected);
    $("#dag").querySelectorAll(".node").forEach(n =>
      n.addEventListener("click", () => select(n.dataset.name === selected ? null : n.dataset.name)));
    $("#gantt").innerHTML = gantt(run);
    $("#gantt").querySelectorAll("[data-task]").forEach(n =>
      n.addEventListener("click", () => select(n.dataset.task)));
    renderLedger();
    renderTask();
  }

  // The ledger panel shows up for runs with ledger tasks, in demo mode: the
  // effectively-once proof (one row per task, or duplicates).
  function renderLedger() {
    const panel = $("#ledger-panel");
    const show = demo.on && run.tasks.some(t => t.type.startsWith("ledger_write"));
    panel.hidden = !show;
    if (!show) return;
    panel.innerHTML = `<h2>Ledger writes</h2>${demoUnavailable()}
      ${!ledgerRows || !ledgerRows.length ? `<p class="muted">No ledger rows for this run yet.</p>` : `
      <table><thead><tr><th>Task</th><th>Account</th><th>Rows</th><th>Written by attempts</th><th>Total</th></tr></thead>
      <tbody>${ledgerRows.map(r => `<tr><td>${esc(r.task)}</td><td>${esc(r.account)}</td>
        <td class="${r.rows > 1 ? "dup" : "ok"}">${esc(r.rows)}${r.rows > 1 ? " (duplicate!)" : ""}</td>
        <td>${esc(r.attempts.join(", "))}</td><td>${esc((r.total / 100).toFixed(2))}</td></tr>`).join("")}</tbody></table>`}
      <p class="muted">ledger_write passes the task's idempotency key, so a retry adds no row;
        ledger_write_unsafe doesn't, so every attempt that reaches the write adds one.</p>`;
  }

  function renderTask() {
    const panel = $("#task-panel");
    const t = run.tasks.find(t => t.name === selected);
    if (!t) {
      panel.innerHTML = `<h2>Tasks</h2>
        <table><thead><tr><th>Task</th><th>Type</th><th>State</th><th>Attempts</th></tr></thead>
        <tbody>${run.tasks.map(t => `<tr class="clickable" data-task="${esc(t.name)}">
          <td>${esc(t.name)}</td><td class="muted">${esc(t.type)}</td><td>${badge(t.state)}</td>
          <td>${esc(t.attempts)}/${esc(t.max_attempts)}</td></tr>`).join("")}</tbody></table>
        <p class="muted">Click a task (here or in the DAG) for its attempts.</p>`;
      panel.querySelectorAll("[data-task]").forEach(r => r.addEventListener("click", () => select(r.dataset.task)));
      return;
    }
    const lease = t.lease_expires_at
      ? `${fmtTime(t.lease_expires_at)} (in ${fmtDuration(new Date(t.lease_expires_at) - new Date(run.as_of))})` : "";
    panel.innerHTML = `
      <div class="toolbar"><h2 style="margin:0;flex:1">${esc(t.name)} ${badge(t.state)}</h2>
        <button id="close-task">Close</button></div>
      <dl class="kv">
        <dt>Task ID</dt><dd class="mono">${esc(t.id)}</dd>
        <dt>Type</dt><dd>${esc(t.type)}</dd>
        <dt>Depends on</dt><dd>${t.depends_on.length ? t.depends_on.map(esc).join(", ") : '<span class="muted">none</span>'}</dd>
        <dt>Attempts</dt><dd>${esc(t.attempts)} of ${esc(t.max_attempts)} used
          ${t.attempt_history.length !== t.attempts ? `<span class="muted">(${t.attempt_history.length} executions)</span>` : ""}</dd>
        ${t.worker_id ? `<dt>Worker</dt><dd class="mono">${esc(t.worker_id)}</dd>` : ""}
        ${lease ? `<dt>Lease expires</dt><dd>${esc(lease)}</dd>` : ""}
        ${t.state === "RETRY_WAIT" ? `<dt>Retry at</dt><dd>${esc(fmtTime(t.run_after))}</dd>` : ""}
        ${t.state === "PENDING" ? `<dt>Waiting on</dt><dd>${esc(t.pending_parents)} parent(s)</dd>` : ""}
      </dl>
      ${demo.on ? demoTaskBox(t) : ""}
      ${t.state === "FAILED" ? `<div class="toolbar" style="margin-top:12px">
        <button class="danger" id="retry">Retry task</button>
        <span class="muted">Re-drive: fresh attempt budget; skipped descendants run again.</span></div>` : ""}
      ${flash}
      <h2 style="margin-top:16px">Attempts</h2>
      ${t.attempt_history.length ? `<table>
        <thead><tr><th>#</th><th>State</th><th>Worker</th><th>Started</th><th>Took</th></tr></thead>
        <tbody>${t.attempt_history.map(a => `<tr>
          <td>${esc(a.number)}</td><td>${badge(a.state)}</td><td class="mono">${esc(a.worker_id)}</td>
          <td>${esc(fmtTime(a.started_at))}</td>
          <td>${esc(fmtDuration((a.finished_at ? new Date(a.finished_at) : new Date(run.as_of)) - new Date(a.started_at)))}
            ${a.finished_at ? "" : '<span class="muted">(running)</span>'}</td></tr>
          ${a.error ? `<tr><td></td><td colspan="4"><pre>${esc(a.error)}</pre></td></tr>` : ""}`).join("")}
        </tbody></table>` : `<p class="muted">Not started yet.</p>`}
      ${t.output != null ? `<h2 style="margin-top:16px">Output</h2><pre>${esc(JSON.stringify(t.output, null, 2))}</pre>` : ""}`;
    $("#close-task").addEventListener("click", () => select(null));
    const lb = $("#show-logs");
    if (lb) lb.addEventListener("click", async () => {
      if (logs && logs.taskId === t.id) { logs = null; renderTask(); return; }
      logs = { taskId: t.id, result: null };
      renderTask();
      logs.result = await fetchLogs(t.id);
      renderTask();
    });
    const btn = $("#retry");
    if (btn) btn.addEventListener("click", async () => {
      btn.disabled = true;
      try {
        const r = await api(`/tasks/${t.id}/retry`, { method: "POST" });
        flash = `<p>Re-driven: task is RUNNABLE${r.unskipped ? `, ${r.unskipped} descendant(s) back to PENDING` : ""}${r.run_reopened ? ", run reopened" : ""}.</p>`;
      } catch (e) {
        flash = `<p class="error">Retry failed: ${esc(e.message)}</p>`;
      }
      tick();
    });
  }

  // demoTaskBox: the selected task's worker container, with controls, and
  // its logs across every container.
  function demoTaskBox(t) {
    const last = t.attempt_history[t.attempt_history.length - 1];
    const workerId = t.worker_id || (last && last.worker_id);
    const c = containerFor(workerId);
    const showing = logs && logs.taskId === t.id;
    return `<div class="demo-box"><h3>Demo</h3>
      ${demoUnavailable()}
      ${workerId ? `<p>${t.worker_id ? "Running on" : "Last ran on"} <span class="mono">${esc(workerId)}</span>
        ${c ? `<br>container <b>${esc(c.name)}</b> ${controls(c)}` : demo.error ? "" : `<span class="muted">(container not found: restarted under a new ID?)</span>`}</p>` : ""}
      <button id="show-logs">${showing ? "Hide logs" : "Show this task's logs (all containers)"}</button>
      ${showing ? `<div style="margin-top:8px">${logs.result ? renderLogs(logs.result) : '<p class="muted">Searching…</p>'}</div>` : ""}
    </div>`;
  }

  return {
    async refresh() {
      ticks++;
      if (demo.on) {
        await refreshDemo();
        if (run && run.tasks.some(t => t.type.startsWith("ledger_write"))) {
          ledgerRows = await api(`/demo/ledger?run=${encodeURIComponent(runId)}`).catch(() => null);
        }
        // Refresh open logs every third poll: it reads every container's log.
        if (logs && logs.result && ticks % 3 === 0) logs.result = await fetchLogs(logs.taskId);
      }
      try {
        run = await api(`/runs/${encodeURIComponent(runId)}`);
      } catch (e) {
        if (e.status === 404 || e.status === 400) {
          view.innerHTML = `<div class="sub"><a href="#/runs">&larr; Runs</a></div><div class="panel empty">${esc(e.message)}</div>`;
          current = null;
          return;
        }
        throw e;
      }
      render();
    },
  };
}

function legend() {
  return `<div class="legend">${TASK_STATES.map(s =>
    `<span><i style="background:${STATE_COLORS[s]}"></i>${s}</span>`).join("")}</div>`;
}

// dagSvg lays the DAG out left to right: each task's column is its longest
// path from a root, and tasks within a column are ordered by the average
// row of their parents (a couple of barycenter passes), which keeps most
// edges short and uncrossed. Good enough for workflow-sized graphs.
function dagSvg(tasks, selected) {
  const W = 168, H = 44, HG = 56, VG = 18, PAD = 12;
  const byName = new Map(tasks.map(t => [t.name, t]));
  const level = new Map();
  const lvl = name => {
    if (level.has(name)) return level.get(name);
    level.set(name, 0); // guards against cycles (the API rejects them anyway)
    const t = byName.get(name);
    const l = t && t.depends_on.length ? 1 + Math.max(...t.depends_on.map(lvl)) : 0;
    level.set(name, l);
    return l;
  };
  tasks.forEach(t => lvl(t.name));

  const layers = [];
  tasks.forEach(t => (layers[level.get(t.name)] ||= []).push(t.name));
  const row = new Map();
  layers.forEach(layer => layer.forEach((n, i) => row.set(n, i)));
  for (let pass = 0; pass < 2; pass++) {
    for (let i = 1; i < layers.length; i++) {
      const bary = n => {
        const ps = byName.get(n).depends_on;
        return ps.length ? ps.reduce((a, p) => a + row.get(p), 0) / ps.length : row.get(n);
      };
      layers[i].sort((a, b) => bary(a) - bary(b) || a.localeCompare(b));
      layers[i].forEach((n, j) => row.set(n, j));
    }
  }

  const tallest = Math.max(1, ...layers.map(l => l.length));
  const pos = new Map();
  layers.forEach((layer, li) => {
    const offset = ((tallest - layer.length) * (H + VG)) / 2;
    layer.forEach((n, i) => pos.set(n, { x: PAD + li * (W + HG), y: PAD + offset + i * (H + VG) }));
  });
  const width = PAD * 2 + layers.length * W + Math.max(0, layers.length - 1) * HG;
  const height = PAD * 2 + tallest * H + (tallest - 1) * VG;

  const edges = [];
  tasks.forEach(t => t.depends_on.forEach(p => {
    const a = pos.get(p), b = pos.get(t.name);
    if (!a || !b) return;
    const x1 = a.x + W, y1 = a.y + H / 2, x2 = b.x, y2 = b.y + H / 2, dx = HG / 2;
    const done = byName.get(p).state === "SUCCEEDED";
    edges.push(`<path class="edge${done ? " done" : ""}" marker-end="url(#arrow${done ? "-done" : ""})"
      d="M${x1},${y1} C${x1 + dx},${y1} ${x2 - dx},${y2} ${x2 - 4},${y2}"/>`);
  }));

  const nodes = tasks.map(t => {
    const { x, y } = pos.get(t.name);
    const label = t.name.length > 22 ? t.name.slice(0, 21) + "…" : t.name;
    const sub = `${t.type} · ${t.attempts}/${t.max_attempts}${t.state === "RETRY_WAIT" ? " · retry" : ""}`;
    const cls = ["node", t.state, LIGHT_STATES.has(t.state) ? "light" : "", t.name === selected ? "selected" : ""].join(" ");
    return `<g class="${cls}" data-name="${esc(t.name)}" transform="translate(${x},${y})">
      <title>${esc(t.name)}: ${esc(t.state)}${t.last_error ? "\n" + esc(t.last_error.slice(0, 300)) : ""}</title>
      <rect width="${W}" height="${H}" rx="7" fill="${STATE_COLORS[t.state] || "#999"}"
        ${t.state === "SKIPPED" ? 'stroke-dasharray="4 3"' : ""}/>
      <text x="10" y="18">${esc(label)}</text>
      <text class="sub" x="10" y="34">${esc(sub)}</text>
    </g>`;
  });

  return `<svg width="${width}" height="${height}" viewBox="0 0 ${width} ${height}">
    <defs>
      <marker id="arrow" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" orient="auto">
        <path d="M0,0 L10,5 L0,10 z" fill="#94a3b8"/></marker>
      <marker id="arrow-done" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" orient="auto">
        <path d="M0,0 L10,5 L0,10 z" fill="${STATE_COLORS.SUCCEEDED}"/></marker>
    </defs>
    ${edges.join("")}${nodes.join("")}</svg>`;
}

// gantt draws every attempt of every task on one time axis, from the run's
// creation to its end (or the database's now() while it runs).
function gantt(run) {
  const t0 = new Date(run.created_at).getTime();
  const t1 = Math.max(t0 + 1, new Date(run.finished_at || run.as_of).getTime());
  const pct = t => ((t - t0) / (t1 - t0)) * 100;
  const rows = run.tasks.map(t => {
    const bars = t.attempt_history.map(a => {
      const s = new Date(a.started_at).getTime();
      const e = a.finished_at ? new Date(a.finished_at).getTime() : t1;
      const tip = `${t.name} #${a.number} ${a.state}\nworker ${a.worker_id}\n${fmtTime(a.started_at)} → ${a.finished_at ? fmtTime(a.finished_at) : "now"} (${fmtDuration(e - s)})${a.error ? "\n" + a.error.slice(0, 300) : ""}`;
      return `<div class="bar" title="${esc(tip)}"
        style="left:${pct(s)}%;width:${Math.max(0.4, pct(e) - pct(s))}%;background:${STATE_COLORS[a.state] || "#999"}"></div>`;
    }).join("");
    return `<div class="row" data-task="${esc(t.name)}" style="cursor:pointer;grid-template-columns:120px 1fr">
      <span class="muted" style="overflow:hidden;text-overflow:ellipsis;white-space:nowrap" title="${esc(t.name)}">${esc(t.name)}</span>
      <div class="track">${bars}</div></div>`;
  }).join("");
  return `<div class="timeline">${rows}
    <div class="axis" style="margin-left:128px"><span>${esc(fmtTime(run.created_at))}</span><span>+${esc(fmtDuration(t1 - t0))}</span></div>
    <div class="legend">${["RUNNING", "SUCCEEDED", "FAILED", "LEASE_EXPIRED", "RELEASED"].map(s =>
      `<span><i style="background:${STATE_COLORS[s]}"></i>${s}</span>`).join("")}</div></div>`;
}

// ---------- cluster ----------

function clusterPage(view) {
  view.innerHTML = `
    <h1>Cluster</h1>
    <div class="sub">Leadership from the leader_lease row; nodes from their presence reports; queue from the task table.</div>
    <div class="grid cards" id="cards"></div>
    <div class="grid two" style="margin-top:16px">
      <div class="panel"><h2>Nodes</h2><div id="nodes"></div></div>
      <div class="panel"><h2>Leader</h2><div id="leader"></div></div>
    </div>`;

  // Stopped nodes (graceful shutdowns, old container IDs) pile up over a
  // session; they are hidden unless asked for. Lost ones (crashed, paused)
  // always show: they are the interesting ones.
  let showStopped = false;
  view.addEventListener("click", e => {
    if (e.target.id === "toggle-stopped") { showStopped = !showStopped; tick(); }
  });

  return {
    async refresh() {
      await refreshDemo();
      const c = await api("/cluster");
      const q = c.queue;
      const card = (num, label, color) =>
        `<div class="panel card" style="margin:0"><div class="num" ${color ? `style="color:${color}"` : ""}>${esc(num)}</div>
          <div class="label">${esc(label)}</div></div>`;
      $("#cards").innerHTML =
        ["RUNNABLE", "RUNNING", "RETRY_WAIT", "PENDING"].map(s => card(q.by_state[s] ?? 0, s, STATE_COLORS[s])).join("") +
        card(q.claimable, "claimable now") +
        card(fmtDuration(q.oldest_claimable_seconds * 1000) || "0ms", "oldest claimable wait") +
        card(q.outbox_pending, "outbox undelivered");

      const l = c.leader;
      $("#leader").innerHTML = !l ? `<p class="muted">No scheduler has been elected yet.</p>` : `
        <dl class="kv">
          <dt>Holder</dt><dd class="mono">${esc(l.holder)}</dd>
          <dt>Epoch</dt><dd><b>${esc(l.epoch)}</b> <span class="muted">(fencing token)</span></dd>
          <dt>Status</dt><dd>${l.valid ? badge("alive", "leading") : badge("lost", "lease expired: failover in progress")}</dd>
          <dt>Term started</dt><dd>${esc(fmtTime(l.acquired_at))}</dd>
          <dt>Lease expires</dt><dd>${esc(fmtTime(l.expires_at))}</dd>
        </dl>`;

      const now = Date.now();
      const rank = n => (n.alive ? 0 : n.stopped_at ? 2 : 1);
      const all = [...c.nodes].sort((a, b) => rank(a) - rank(b) || a.kind.localeCompare(b.kind) || a.id.localeCompare(b.id));
      const stopped = all.filter(n => rank(n) === 2).length;
      const nodes = showStopped ? all : all.filter(n => rank(n) < 2);
      $("#nodes").innerHTML = !c.nodes.length ? `<p class="muted">No nodes have reported yet.</p>` : `
        ${demo.on ? demoUnavailable() : ""}
        <table><thead><tr><th>Kind</th><th>Node</th><th>Status</th><th>Load</th><th>Last seen</th>${demo.on ? "<th>Container</th>" : ""}</tr></thead>
        <tbody>${nodes.map(n => {
          const status = n.stopped_at ? badge("stopped") : n.alive ? badge("alive") : badge("lost", "lost");
          const load = n.kind === "worker" && n.capacity
            ? `<span class="meter"><span style="width:${Math.min(100, ((n.in_flight || 0) / n.capacity) * 100)}%"></span></span>
               ${esc(n.in_flight ?? 0)}/${esc(n.capacity)}
               ${n.running_tasks !== (n.in_flight ?? 0) ? `<span class="muted" title="RUNNING task rows still leased to this node">(${esc(n.running_tasks)} leased)</span>` : ""}`
            : "";
          return `<tr><td>${esc(n.kind)}</td>
            <td class="mono">${esc(n.id)} ${n.leader ? badge("leader", "★ leader") : ""}</td>
            <td>${status}</td><td>${load}</td>
            <td>${esc(fmtDuration(now - new Date(n.last_seen_at)))} ago</td>
            ${demo.on ? `<td>${controls(containerFor(n.id))}</td>` : ""}</tr>`;
        }).join("")}</tbody></table>
        ${stopped ? `<p><a href="javascript:void 0" id="toggle-stopped">${showStopped ? "Hide" : "Show"} ${stopped} stopped node(s)</a></p>` : ""}`;
    },
  };
}

// ---------- demo page ----------

// The demo workflows. Registered on first use: starting a run of a
// workflow that doesn't exist yet registers it and tries again.
const DEMO_WORKFLOWS = {
  etl: { name: "etl", tasks: [
    { name: "extract", type: "sleep", timeout: "1m", params: { duration: "3s" } },
    { name: "clean", type: "sleep", timeout: "1m", depends_on: ["extract"], params: { duration: "6s" } },
    { name: "enrich", type: "flaky", timeout: "1m", depends_on: ["extract"], params: { failure_probability: 0.5 },
      retry: { max_attempts: 5, base_delay: "500ms", max_delay: "3s" } },
    { name: "score", type: "sleep", timeout: "1m", depends_on: ["extract"], params: { duration: "8s" } },
    { name: "load", type: "echo", timeout: "1m", depends_on: ["clean", "enrich", "score"] },
  ] },
  long: { name: "long", tasks: [
    { name: "crunch", type: "sleep", timeout: "2m", params: { duration: "25s" },
      retry: { max_attempts: 3, base_delay: "100ms", max_delay: "1s" } },
  ] },
  pay: { name: "pay", tasks: [
    { name: "safe", type: "ledger_write", timeout: "2m", params: { account: "acct-1", amount: 1000, hold: "30s" },
      retry: { max_attempts: 3, base_delay: "100ms", max_delay: "1s" } },
    { name: "unsafe", type: "ledger_write_unsafe", timeout: "2m", params: { account: "acct-2", amount: 1000, hold: "30s" },
      retry: { max_attempts: 3, base_delay: "100ms", max_delay: "1s" } },
  ] },
  fragile: { name: "fragile", tasks: [
    { name: "call_api", type: "flaky", timeout: "1m", params: { failure_probability: 0.8 } },
    { name: "report", type: "echo", timeout: "1m", depends_on: ["call_api"] },
  ] },
};

async function startDemoRun(name) {
  const post = (path, body) => api(path, {
    method: "POST", headers: { "Content-Type": "application/json", Accept: "application/json" },
    body: body === undefined ? undefined : JSON.stringify(body),
  });
  try {
    return await post(`/workflows/${name}/runs`);
  } catch (e) {
    if (e.code !== "workflow_not_found") throw e;
    await post("/workflows", DEMO_WORKFLOWS[name]);
    return post(`/workflows/${name}/runs`);
  }
}

const SCENARIOS = [
  {
    id: "happy", title: "1. Happy path", workflow: "etl", runs: 3,
    steps: ["Start 3 runs; open one.", "Watch the DAG go blue → amber → green; enrich may flash purple (retry).",
            "Point at the attempt timeline: three branches in parallel. Grafana: throughput and queue depth."],
    say: "Children are promoted in the same transaction that completes their parent (D1); SKIP LOCKED means no two workers claim one task.",
    open: () => "#/runs",
  },
  {
    id: "crash", title: "2. Kill a worker mid-task", workflow: "long", task: "crunch",
    steps: ["Start the run; crunch is selected.", "Press Kill on its worker container (in the task panel).",
            "It stays amber until the lease expires, then a LEASE_EXPIRED bar and a new attempt elsewhere.",
            "Press “Show this task's logs”: one task's story across worker and scheduler."],
    say: "Nobody told the system the worker died: it stopped renewing its lease, and the fenced reaper took the task back.",
  },
  {
    id: "zombie", title: "3. The zombie (effectively-once)", workflow: "pay", task: "safe",
    steps: ["Start the run; both tasks write the ledger at once, then hold for 30s.",
            "Within a few seconds, Pause the worker of safe (and of unsafe, if it's another container).",
            "Wait ~15s: both are reaped and re-run elsewhere, writing again.",
            "Unpause. The Ledger panel: safe has 1 row, unsafe has 2."],
    say: "The write really happened twice; the idempotency key stable across attempts (D10) made the result happen once.",
  },
  {
    id: "failover", title: "4. Leader failover",
    steps: ["Note the leader and its epoch below (or on the Cluster page).", "Kill the leader container.",
            "Within ~13s another scheduler leads with epoch + 1. Then Stop the new leader: takeover is instant (it resigns)."],
    say: "The epoch is the fencing token: every leader write checks it in its own transaction, so a paused ex-leader can't write.",
  },
  {
    id: "deadletter", title: "5. Dead letter & re-drive", workflow: "fragile", task: "call_api",
    steps: ["Start runs until one FAILS (≈80%): call_api red, report SKIPPED.", "Read the error in the attempts list.",
            "Press Retry task: run reopens, report back to PENDING. Retry again if it fails."],
    say: "Failures are kept with their history; re-drive is one transaction (task, descendants, run). A double-click gets 409.",
  },
];

function demoPage(view) {
  view.innerHTML = `
    <h1>Demo</h1>
    <div class="sub">Everything for the live demo, no terminal needed. Keep Grafana open beside this tab.</div>
    <div class="panel" id="demo-setup"></div>
    <div class="scenarios" id="scenarios"></div>
    <div class="grid two" style="margin-top:16px">
      <div class="panel"><h2>Worker & scheduler containers</h2><div id="demo-containers"></div></div>
      <div class="panel"><h2>Recent ledger writes</h2><div id="demo-ledger"></div></div>
    </div>`;

  $("#scenarios").innerHTML = SCENARIOS.map(sc => `
    <div class="scenario">
      <h3>${esc(sc.title)}</h3>
      <ol>${sc.steps.map(s => `<li>${esc(s)}</li>`).join("")}</ol>
      <div class="say">“${esc(sc.say)}”</div>
      <div class="actions">${sc.workflow
        ? `<button class="primary" data-scenario="${sc.id}">Start ${sc.runs ? sc.runs + " runs" : "run"}</button>`
        : `<span id="leader-controls"></span>`}</div>
    </div>`).join("");

  view.querySelectorAll("[data-scenario]").forEach(b => b.addEventListener("click", async () => {
    const sc = SCENARIOS.find(s => s.id === b.dataset.scenario);
    b.disabled = true;
    try {
      let run;
      for (let i = 0; i < (sc.runs || 1); i++) run = await startDemoRun(sc.workflow);
      location.hash = sc.open ? sc.open() : `#/run/${run.id}` + (sc.task ? `?task=${sc.task}` : "");
    } catch (e) {
      toast(`Could not start ${sc.workflow}: ${e.message}`, true);
      b.disabled = false;
    }
  }));

  let status = null;

  return {
    async refresh() {
      await refreshDemo();
      if (!status && !demo.error) status = await api("/demo/status").catch(() => null);
      const [cluster, ledgerRows] = await Promise.all([
        api("/cluster"),
        demo.error ? Promise.resolve(null) : api("/demo/ledger").catch(() => null),
      ]);

      const host = `${location.protocol}//${location.hostname}`;
      $("#demo-setup").innerHTML = demo.error ? `<h2>Setup</h2>${demoUnavailable()}
          <p class="muted">The scenario buttons still start runs; killing and pausing containers needs the demo service.</p>`
        : !status ? "" : `<h2>Setup</h2>
          <p>Lease <b>${status.lease_seconds}s</b>, heartbeat ${status.heartbeat_seconds}s, reaper every ${status.reaper_seconds}s
          ${status.lease_seconds > 15
            ? `<span class="error"> These are the normal timings: recovery takes ~${Math.round(status.lease_seconds + status.reaper_seconds)}s. <code>make demo</code> uses 10s leases.</span>`
            : `<span class="ok"> ✓ demo timings</span>`}</p>
          <p><a href="${host}:${status.grafana_port}" target="_blank">Open Grafana ↗</a> &nbsp;
             <a href="${host}:${status.prometheus_port}/targets" target="_blank">Prometheus targets ↗</a></p>`;

      // Leader controls on the failover card.
      const lc = $("#leader-controls");
      if (lc) {
        const l = cluster.leader;
        const node = l && cluster.nodes.find(n => n.id === l.holder);
        lc.innerHTML = !l ? `<span class="muted">No leader elected yet.</span>`
          : `<div>Leader <span class="mono">${esc(l.holder)}</span>, epoch <b>${esc(l.epoch)}</b>
             ${l.valid ? "" : badge("lost", "failover in progress")}</div>
             <div style="margin-top:6px">${node ? controls(containerFor(node.id)) : ""}</div>`;
      }

      const leaderHost = cluster.leader && cluster.leader.valid ? cluster.leader.holder.split("-")[0] : null;
      $("#demo-containers").innerHTML = demo.error ? demoUnavailable() : !demo.containers.length
        ? `<p class="muted">No containers found.</p>`
        : `<table><thead><tr><th>Container</th><th>Role</th><th></th></tr></thead><tbody>${demo.containers.map(c => {
            const node = cluster.nodes.find(n => n.id.split("-")[0] === c.id && n.alive);
            const role = c.id === leaderHost ? badge("leader", "★ leader")
              : node && node.kind === "worker" ? `${esc(node.in_flight ?? 0)}/${esc(node.capacity)} tasks` : "";
            return `<tr><td>${esc(c.name)}<div class="muted mono">${esc(c.id)}</div></td><td>${role}</td><td>${controls(c)}</td></tr>`;
          }).join("")}</tbody></table>`;

      $("#demo-ledger").innerHTML = !ledgerRows ? (demo.error ? "" : `<p class="muted">Ledger unavailable.</p>`)
        : !ledgerRows.length ? `<p class="muted">No ledger writes yet. Run scenario 3.</p>`
        : `<table><thead><tr><th>Run</th><th>Task</th><th>Rows</th></tr></thead><tbody>${ledgerRows.map(r => `<tr>
            <td><a class="mono" href="#/run/${esc(r.task_key.split(":")[0])}">${esc(shortId(r.task_key))}</a></td>
            <td>${esc(r.task)}</td>
            <td class="${r.rows > 1 ? "dup" : "ok"}">${esc(r.rows)}${r.rows > 1 ? " duplicate!" : ""}</td></tr>`).join("")}</tbody></table>`;
    },
  };
}

route();
