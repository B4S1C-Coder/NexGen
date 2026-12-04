const $ = (s, el = document) => el.querySelector(s);
const el = (tag, attrs = {}, ...kids) => {
  const n = document.createElement(tag);
  for (const [k, v] of Object.entries(attrs)) k === "class" ? (n.className = v) : n.setAttribute(k, v);
  for (const k of kids) n.append(k);
  return n;
};
const SVG = "http://www.w3.org/2000/svg";
const sv = (tag, attrs = {}) => {
  const n = document.createElementNS(SVG, tag);
  for (const [k, v] of Object.entries(attrs)) n.setAttribute(k, v);
  return n;
};
const store = {
  get(k) { try { return localStorage.getItem(k); } catch { return null; } },
  set(k, v) { try { localStorage.setItem(k, v); } catch {} },
};

const state = {
  session: store.get("nexgen.session") || crypto.randomUUID(),
  topology: {},
  levels: {},
  recent: {},
  focus: { symptom: null, culprit: null, rejected: [] },
  busy: false,
};
store.set("nexgen.session", state.session);

const SUGGESTIONS = [
  "The gateway is returning 502s on checkout, find the root cause.",
  "Why are logins failing on the auth service?",
  "Payments has been slow in the last 30 minutes, what's wrong?",
  "How do I fail over db-primary?",
];

const STAGES = {
  intent: "Read the question",
  planner: "Planned the investigation",
  executor: "Searched logs and runbooks",
  anomaly: "Scored unusual log patterns",
  reasoner: "Ranked and checked suspects",
  final: "Wrote the report",
};

async function getJSON(url) {
  const r = await fetch(url);
  if (!r.ok) throw new Error(`${url} returned ${r.status}`);
  return r.json();
}

async function loadStatus() {
  const list = $("#health");
  try {
    const s = await getJSON("/dashboard/status");
    list.replaceChildren(
      ...Object.entries(s.services).map(([name, h]) => el("li", { class: h.up ? "up" : "down", title: h.up ? "running" : "not reachable" }, name)),
      el("li", { class: "info" }, s.mock_services ? "Demo data" : "Live data"),
      el("li", { class: "info" }, s.llm ? `LLM: ${s.model}` : "Rules only, no LLM"),
    );
  } catch {
    list.replaceChildren(el("li", { class: "down" }, "master"));
  }
}

function computeLevels(graph) {
  const names = new Set(Object.keys(graph));
  Object.values(graph).forEach((n) => (n.dependencies || []).forEach((d) => names.add(d)));
  const level = {};
  const visit = (name, depth, seen) => {
    if (seen.has(name)) return;
    level[name] = Math.max(level[name] ?? 0, depth);
    (graph[name]?.dependencies || []).forEach((d) => visit(d, depth + 1, new Set([...seen, name])));
  };
  const called = new Set(Object.values(graph).flatMap((n) => n.dependencies || []));
  [...names].filter((n) => !called.has(n)).forEach((r) => visit(r, 0, new Set()));
  names.forEach((n) => (level[n] ??= 0));
  return level;
}

function pathBetween(from, to) {
  const graph = state.topology;
  const noisy = (n) => (state.recent[n]?.errors ? 2 : state.recent[n]?.warns ? 1 : 0);
  let best = null;
  const walk = (node, path) => {
    if (node === to) {
      const score = path.reduce((a, n) => a + noisy(n), 0) * 100 - path.length;
      if (!best || score > best.score) best = { score, path: [...path] };
      return;
    }
    for (const d of graph[node]?.dependencies || []) if (!path.includes(d)) walk(d, [...path, d]);
  };
  walk(from, [from]);
  if (!best) return [];
  return best.path.slice(1).map((n, i) => `${best.path[i]}>${n}`);
}

function orderRows(rows, levels) {
  const x = {};
  const depth = Math.max(...Object.keys(rows).map(Number));
  rows[0]?.forEach((n, i) => (x[n] = i / Math.max(1, rows[0].length)));
  for (let l = 1; l <= depth; l++) {
    const callers = (n) => Object.entries(state.topology).filter(([, v]) => (v.dependencies || []).includes(n)).map(([k]) => k);
    rows[l].sort((a, b) => {
      const avg = (n) => { const c = callers(n).filter((k) => k in x); return c.length ? c.reduce((s, k) => s + x[k], 0) / c.length : 0.5; };
      return avg(a) - avg(b) || a.localeCompare(b);
    });
    rows[l].forEach((n, i) => (x[n] = i / Math.max(1, rows[l].length - 1 || 1)));
  }
}

function drawMap() {
  const svg = $("#map");
  const levels = state.levels;
  const rows = {};
  Object.entries(levels).forEach(([n, l]) => (rows[l] ||= []).push(n));
  Object.values(rows).forEach((r) => r.sort());
  orderRows(rows, levels);
  const W = 640, RH = 76, BW = 118, BH = 40;
  const H = Object.keys(rows).length * RH + 10;
  const pos = {};
  Object.entries(rows).forEach(([l, names]) => {
    names.forEach((n, i) => (pos[n] = { x: ((i + 0.5) * W) / names.length, y: 30 + l * RH }));
  });
  svg.setAttribute("viewBox", `0 0 ${W} ${H}`);
  svg.replaceChildren();
  const defs = sv("defs");
  for (const [id, color] of [["arrow", "#c9d0cc"], ["arrow-hot", "#a83a32"]]) {
    const m = sv("marker", { id, viewBox: "0 0 10 10", refX: 9, refY: 5, markerWidth: 7, markerHeight: 7, orient: "auto" });
    m.append(sv("path", { d: "M0,0 L10,5 L0,10 z", fill: color }));
    defs.append(m);
  }
  svg.append(defs);

  const { symptom, culprit, rejected } = state.focus;
  const hot = new Set(symptom && culprit && symptom !== culprit ? pathBetween(symptom, culprit) : []);
  for (const [name, node] of Object.entries(state.topology)) {
    for (const dep of node.dependencies || []) {
      const a = pos[name], b = pos[dep];
      const d = `M${a.x},${a.y + BH / 2} C${a.x},${a.y + BH / 2 + 28} ${b.x},${b.y - BH / 2 - 28} ${b.x},${b.y - BH / 2 - 2}`;
      svg.append(sv("path", { d, class: hot.has(`${name}>${dep}`) ? "edge path" : "edge" }));
    }
  }
  for (const [name, p] of Object.entries(pos)) {
    const r = state.recent[name] || {};
    const cls = ["node"];
    if (r.errors) cls.push("error"); else if (r.warns) cls.push("warn");
    if (rejected.includes(name)) cls.push("rejected");
    if (name === symptom) cls.push("symptom");
    if (name === culprit) cls.push("culprit");
    const g = sv("g", { class: cls.join(" "), transform: `translate(${p.x - BW / 2},${p.y - BH / 2})` });
    g.append(sv("rect", { width: BW, height: BH, rx: 6 }));
    const t = sv("text", { x: BW / 2, y: r.errors || r.warns ? 14 : BH / 2 });
    t.textContent = name;
    g.append(t);
    if (r.errors || r.warns) {
      const c = sv("text", { x: BW / 2, y: 29, class: "count" });
      const plural = (n, w) => `${n} ${w}${n === 1 ? "" : "s"}`;
      c.textContent = [r.errors && plural(r.errors, "error"), r.warns && plural(r.warns, "warning")].filter(Boolean).join(", ");
      g.append(c);
    }
    const title = sv("title");
    title.textContent = name === culprit ? `${name}: root cause` : name === symptom ? `${name}: where the symptom was reported` : name;
    g.append(title);
    svg.append(g);
  }
}

function caption(text) { $("#map-caption").textContent = text; }

async function loadTopology() {
  try {
    state.topology = await getJSON("/topology");
    state.levels = computeLevels(state.topology);
    drawMap();
  } catch { caption("The service map could not be loaded."); }
}

async function loadTimeline() {
  const panel = $("#panel-timeline");
  let data;
  try { data = await getJSON("/dashboard/timeline?minutes=60"); } catch { data = { times: [], series: {} }; }
  state.recent = {};
  const names = Object.keys(data.series).sort((a, b) => sum(data.series[b].ERROR) - sum(data.series[a].ERROR));
  if (!names.length) {
    panel.replaceChildren(el("p", { class: "note" },
      data.unavailable ? "No log statistics yet. Start the telemetry service, or add logs from the Add logs tab." :
      "No logs in the last hour. Ask a question or add logs to see activity here."));
    drawMap();
    return;
  }
  const max = Math.max(1, ...names.flatMap((n) => data.series[n].total));
  const rows = names.map((name) => {
    const s = data.series[name];
    const err = (s.ERROR || []).map((v, i) => v + (s.FATAL?.[i] || 0));
    const warn = s.WARN || s.WARNING || [];
    state.recent[name] = { errors: sum(err), warns: sum(warn) };
    const svg = sv("svg", { viewBox: `0 0 ${s.total.length} 26`, preserveAspectRatio: "none", "aria-hidden": "true" });
    s.total.forEach((t, i) => {
      const h = (v) => (v / max) * 26;
      const e = err[i] || 0, w = warn[i] || 0;
      svg.append(sv("rect", { x: i + 0.1, width: 0.8, y: 26 - h(t), height: h(t), fill: "#c9d0cc" }));
      svg.append(sv("rect", { x: i + 0.1, width: 0.8, y: 26 - h(e + w), height: h(w), fill: "#b9821b" }));
      svg.append(sv("rect", { x: i + 0.1, width: 0.8, y: 26 - h(e), height: h(e), fill: "#a83a32" }));
    });
    return el("div", { class: "spark" }, el("span", {}, name), svg,
      el("span", { class: "n", title: "errors / all lines" }, `${sum(err)} / ${sum(s.total)}`));
  });
  const first = data.times[0] ? new Date(data.times[0]) : null;
  panel.replaceChildren(
    el("div", { class: "legend" },
      el("span", {}, el("i", { style: "background:#a83a32" }), "errors"),
      el("span", {}, el("i", { style: "background:#b9821b" }), "warnings"),
      el("span", {}, el("i", { style: "background:#c9d0cc" }), "other lines"),
      el("span", {}, data.demo ? "Demo data from the last incident you asked about" : first ? `Since ${first.toLocaleTimeString()}, one bar per minute` : "")),
    ...rows,
  );
  drawMap();
}
const sum = (a) => (a || []).reduce((x, y) => x + y, 0);

async function loadAlerts() {
  const panel = $("#panel-alerts");
  let alerts = [];
  try { alerts = await getJSON("/dashboard/alerts"); } catch {}
  $("#alert-count").textContent = alerts.length ? alerts.length : "";
  if (!alerts.length) {
    panel.replaceChildren(el("p", { class: "note" }, "No early warnings. The telemetry service checks error rates every minute and warns when a service spikes, trends towards a spike, or logs an error pattern it has never seen."));
    return;
  }
  panel.replaceChildren(...alerts.map((a) => el("div", { class: `alert ${a.severity}` },
    el("strong", {}, a.message),
    el("small", {}, `${new Date(a.detected_at).toLocaleString()}${a.eta_minutes ? `, expected in about ${a.eta_minutes} min` : ""}`))));
}

async function loadHistory() {
  const panel = $("#panel-history");
  let items = [];
  try { items = await getJSON("/incidents"); } catch {}
  if (!items.length) { panel.replaceChildren(el("p", { class: "note" }, "Investigations you run appear here.")); return; }
  panel.replaceChildren(...items.map((i) => {
    const b = el("button", { type: "button" }, i.question);
    b.addEventListener("click", () => ask(i.question));
    return el("div", { class: "past" }, b, el("br"),
      el("small", {}, `${i.root_cause ? `Root cause ${i.root_cause}` : "No root cause"}, confidence ${Math.round(i.confidence * 100)}%, ${Math.round(i.latency_ms)} ms`));
  }));
}

function selectTab(name) {
  document.querySelectorAll("[role=tab]").forEach((t) => t.setAttribute("aria-selected", String(t.dataset.tab === name)));
  document.querySelectorAll("[role=tabpanel]").forEach((p) => (p.hidden = p.id !== `panel-${name}`));
}

function stepItem(list, stage) {
  let li = list.querySelector(`[data-stage="${stage}"]`);
  if (!li) {
    list.querySelectorAll(".live").forEach((n) => n.classList.replace("live", "done"));
    li = el("li", { "data-stage": stage, class: "live" }, el("span", {}, STAGES[stage] || stage), el("span", { class: "ms" }));
    list.append(li);
  }
  return li;
}

function detail(li, text, code) {
  if (!text && !code) return;
  const d = el("span", { class: "detail" }, text || "");
  if (code) d.append(el("code", {}, code));
  li.append(d);
}

const realQuery = (kql) => (kql && kql !== "(fixture)" ? kql : null);

function describe(stage, ev) {
  if (stage === "intent") {
    const d = ev.data;
    const route = d.logs_needed && d.docs_needed ? "logs and runbooks" : d.logs_needed ? "logs" : "runbooks";
    const svc = d.index_hints.map((h) => h.replace("-*", "")).join(", ");
    return `Needs ${route}${svc ? ` for ${svc}` : ""}${d.time_from ? `, window ${d.time_from}` : ""}${d.follow_up ? " (follow-up)" : ""}`;
  }
  if (stage === "planner") return ev.data.nodes.map((n) => n.action_type.toLowerCase().replace("_", " ")).join(", then ");
  if (stage === "executor") return `${ev.logs} log lines, ${ev.docs} documents${ev.errors?.length ? `. ${ev.errors.join("; ")}` : ""}${realQuery(ev.kql) ? ". Log query: " : ""}`;
  if (stage === "anomaly") {
    if (ev.data.status === "failure") return "Telemetry service unavailable, continuing without it";
    return ev.data.services.slice(0, 3).map((s) => `${s.service} ${s.score.toFixed(2)}`).join(", ");
  }
  if (stage === "reasoner") return ev.trace.join("\n");
  return "";
}

function renderReport(report, diagnostic) {
  const node = $("#report-tpl").content.firstElementChild.cloneNode(true);
  node.classList.add(report.root_cause_service ? "found" : diagnostic ? "unclear" : "answer");
  $(".summary", node).textContent = report.root_cause_summary;
  const pct = Math.round(report.confidence * 100);
  $(".meter span", node).style.width = `${pct}%`;
  $(".value", node).textContent = `${pct}% confidence${report.mttr_estimate_minutes ? `, about ${report.mttr_estimate_minutes} min to fix` : ""}`;
  const actions = $(".actions", node);
  report.recommended_actions.forEach((a) => actions.append(el("li", {}, a)));
  if (!report.recommended_actions.length) actions.remove();
  const ev = $(".evidence ul", node);
  const labels = { root_cause: "Root cause", log: "Log", anomaly: "Unusual pattern", runbook: "Runbook", jira: "Jira", slack: "Slack" };
  report.evidence.forEach((e) => {
    const li = el("li", {}, el("span", { class: `ev-kind ${e.type}` }, labels[e.type] || e.type));
    if (e.type === "log") li.append(el("span", { class: "ev-log" }, e.snippet || e.ref));
    else if (e.type === "root_cause") li.append(`${e.ref.replace("service:", "")}: ${e.snippet || ""}`);
    else if (e.type === "anomaly") li.append(`${e.ref.replace("service:", "")}, ${e.snippet}`);
    else li.append(el("span", { class: "mono" }, e.ref));
    ev.append(li);
  });
  if (!report.evidence.length) $(".evidence", node).remove();
  const tr = $(".trace ol", node);
  (report.reasoning_trace_summary || "").split(" | ").filter(Boolean).forEach((t) => tr.append(el("li", {}, t)));
  if (realQuery(report.kql_generated)) tr.append(el("li", {}, "Log query: ", el("code", {}, report.kql_generated)));
  if (!tr.children.length) $(".trace", node).remove();
  return node;
}

async function ask(question) {
  if (state.busy || !question.trim()) return;
  state.busy = true;
  $("#send").disabled = true;
  $("#welcome")?.remove();
  const thread = $("#thread");
  thread.append(el("div", { class: "q" }, question));
  const steps = el("ol", { class: "steps" });
  const turn = el("div", { class: "turn" }, steps);
  thread.append(turn);
  turn.scrollIntoView({ block: "end", behavior: "smooth" });
  state.focus = { symptom: null, culprit: null, rejected: [] };
  drawMap();
  caption("Investigating…");

  try {
    const res = await fetch("/query/stream", {
      method: "POST", headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ question, session_id: state.session }),
    });
    if (!res.ok || !res.body) throw new Error(`Master returned ${res.status}`);
    const reader = res.body.getReader();
    const decoder = new TextDecoder();
    let buffer = "";
    for (;;) {
      const { value, done } = await reader.read();
      if (done) break;
      buffer += decoder.decode(value, { stream: true });
      let cut;
      while ((cut = buffer.indexOf("\n\n")) >= 0) {
        const block = buffer.slice(0, cut);
        buffer = buffer.slice(cut + 2);
        const name = /^event: (.*)$/m.exec(block)?.[1];
        const data = /^data: (.*)$/m.exec(block)?.[1];
        if (name && data && name !== "start") handle(name, JSON.parse(data), steps, turn);
      }
    }
  } catch (err) {
    turn.append(el("p", { class: "note" }, `The investigation stopped: ${err.message}. Check that the Master service is running, then try again.`));
  } finally {
    steps.querySelectorAll(".live").forEach((n) => n.classList.replace("live", "done"));
    state.busy = false;
    $("#send").disabled = false;
    turn.scrollIntoView({ block: "end", behavior: "smooth" });
    loadTimeline(); loadHistory(); loadAlerts();
  }
}

function handle(stage, ev, steps, turn) {
  const li = stepItem(steps, stage);
  if (stage === "final") {
    const r = ev.data;
    const t = r.timings_ms || {};
    const ms = { intent: t.intent_and_plan, executor: t.fetch, reasoner: t.reason_and_validate, final: t.synthesis };
    for (const [s, v] of Object.entries(ms)) {
      const item = steps.querySelector(`[data-stage="${s}"] .ms`);
      if (item && v !== undefined) item.textContent = `${Math.round(v)} ms`;
    }
    li.classList.replace("live", "done");
    const intent = state.intent || {};
    const diagnostic = intent.logs_needed && !intent.is_quantitative;
    turn.append(renderReport(r, diagnostic));
    state.focus.culprit = r.root_cause_service;
    drawMap();
    caption(r.root_cause_service
      ? `${r.root_cause_service} failed first${state.focus.symptom && state.focus.symptom !== r.root_cause_service ? ` and the failure travelled to ${state.focus.symptom} along the red path` : ""}.`
      : diagnostic ? "No root cause could be confirmed for this question."
      : intent.logs_needed ? "Answered from the logs; no diagnosis was needed." : "Answered from the runbooks; no logs were needed.");
    return;
  }
  detail(li, describe(stage, ev), stage === "executor" ? realQuery(ev.kql) : null);
  if (stage === "intent") state.intent = ev.data;
  if (stage === "intent" && ev.data.index_hints[0]) {
    state.focus.symptom = ev.data.index_hints[0].replace("-*", "");
    drawMap();
    caption(`Looking at ${state.focus.symptom} and everything it calls.`);
  }
  if (stage === "reasoner") {
    state.focus.rejected = ev.trace.filter((t) => t.includes(": rejected")).map((t) => t.split(":")[0]);
    drawMap();
  }
}

function init() {
  const box = $("#suggestions");
  SUGGESTIONS.forEach((q) => {
    const b = el("button", { type: "button" }, q);
    b.addEventListener("click", () => ask(q));
    box.append(b);
  });
  $("#ask").addEventListener("submit", (e) => {
    e.preventDefault();
    const q = $("#question");
    ask(q.value);
    q.value = "";
  });
  $("#question").addEventListener("keydown", (e) => {
    if (e.key === "Enter" && !e.shiftKey) { e.preventDefault(); $("#ask").requestSubmit(); }
  });
  document.querySelectorAll("[role=tab]").forEach((t) => t.addEventListener("click", () => selectTab(t.dataset.tab)));
  $("#upload").addEventListener("submit", async (e) => {
    e.preventDefault();
    const out = $("#upload-result");
    const form = new FormData();
    form.append("file", $("#file").files[0]);
    form.append("service", $("#service").value);
    out.textContent = "Indexing…";
    try {
      const r = await fetch("/dashboard/ingest", { method: "POST", body: form });
      const body = await r.json();
      if (!r.ok) throw new Error(body.detail || r.status);
      out.textContent = `Indexed ${body.records} lines as ${body.format} into ${Object.keys(body.indices).join(", ")}. Found ${body.new_templates} new message patterns, ${body.anomalous_records} unusual lines.`;
      loadTimeline(); loadAlerts();
    } catch (err) {
      out.textContent = `Indexing failed: ${err.message}. The telemetry service and Elasticsearch must be running.`;
    }
  });
  loadStatus(); loadTopology().then(loadTimeline); loadAlerts(); loadHistory();
  setInterval(() => { if (!state.busy) { loadTimeline(); loadAlerts(); loadStatus(); } }, 30000);
}

init();
