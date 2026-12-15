/* The single-agent UI: one conversation with the supply-chain agent. Tool calls appear as steps; their results render
   inline as charts, tables, diagrams and approval cards, each with a caption saying what it shows. */
"use strict";

const UI = { session: null, blocks: [], busy: false, attachments: [], overview: null, approvals: {} };
const MARK = `<svg viewBox="0 0 28 28" aria-hidden="true"><path d="M5 19 L11 12.5 L15.5 15.5 L23 7.5"/></svg>`;

// what each tool is doing, in plain words (shown while it runs and in the step list)
const TOOL_LABEL = {
  run_demo: "Setting up the demo (plan + trading network)", run_playbook: "Running the planning playbook", list_datasets: "Looking at available data",
  load_dataset: "Loading demand history", load_table: "Loading a reference table", profile_dataset: "Profiling the data",
  dq_check: "Checking data quality", dq_autofix: "Fixing data issues safely", classify_demand: "Classifying demand patterns",
  backtest_models: "Backtesting forecasting models", forecast: "Forecasting", reconcile_forecast: "Reconciling the hierarchy",
  compare_reconciliation: "Comparing reconciliation methods", compute_inventory_policy: "Computing safety stock and orders",
  simulate_service_level: "Simulating the service level", detect_anomalies: "Looking for demand anomalies", monitor_forecasts: "Checking forecast bias and accuracy",
  scan_exceptions: "Building the exception queue", list_exceptions: "Reading planning exceptions", run_scenario: "Running the what-if scenario",
  estimate_price_elasticity: "Estimating price elasticity", coldstart_forecast: "Forecasting a new item from analogs",
  present: "Preparing a view", visualize: "Drawing a chart", draw_diagram: "Drawing a diagram",
  control_tower: "Reading the control tower", network_overview: "Reading the trading network", list_partners: "Listing trading partners",
  register_partner: "Registering partners", ingest_documents: "Reading partner documents", list_documents: "Looking up documents",
  draft_purchase_orders: "Drafting purchase orders from the plan", validate_purchase_orders: "Checking POs against contracts and the plan",
  approve_purchase_orders: "Approving purchase orders", send_documents: "Sending documents to partners", match_invoices: "Three-way matching invoices",
  release_invoices: "Releasing invoices for payment", partner_scorecards: "Scoring suppliers", promise_orders: "Promising customer orders",
  assess_disruption: "Assessing the disruption", verify_serialization: "Verifying serialized products", open_case: "Opening a case",
  update_case: "Updating a case", list_cases: "Reading cases", search_knowledge: "Searching policies and SOPs", list_agent_profiles: "Reading agent profiles",
  audit_trail: "Reading the audit trail", list_rules: "Reading automation rules", list_artifacts: "Listing results", preview_artifact: "Reading a result",
  artifact_lineage: "Tracing lineage", load_skill: "Loading a playbook skill", lake_overview: "Reading the lakehouse",
  list_connections: "Listing data connections", test_connection: "Testing a connection", browse_connection: "Browsing a data source",
  describe_object: "Reading a table's schema", query_connection: "Querying a data source", table_history: "Reading table history",
  lake_ingest_bronze: "Landing raw data (bronze)", lake_build_silver: "Building clean tables (silver)", lake_publish_gold: "Publishing results (gold)",
  write_back: "Writing results back", lake_read: "Reading the lakehouse",
  plan_job: "Previewing the schedule", schedule_job: "Scheduling the job", list_jobs: "Reading scheduled jobs", job_runs: "Reading job runs",
  run_job_now: "Running the job now", pause_job: "Pausing / resuming the job", delete_job: "Deleting the job",
  diagnose_data_layout: "Measuring skew, partitions and files", generate_spark_job: "Writing the Spark job", check_job_code: "Checking the job code",
};

// ============================================================================================ pipeline rail (top bar)
// Seven stages of the planning loop; each tool lights the stage it belongs to while it runs.
const STAGES = [
  ["connect", "Connect", /^(list_connections|test_connection|browse_connection|describe_object|query_connection|load_dataset|load_table|list_datasets|lake_ingest_bronze|lake_read|lake_overview|lake_history|lake_diff|table_history|ingest_documents|list_documents)$/],
  ["clean", "Clean", /^(dq_\w+|profile_dataset|update_dataset_spec|lake_build_silver|detect_anomalies|classify_demand|diagnose_data_layout)$/],
  ["forecast", "Forecast", /^(forecast|backtest_models|coldstart_forecast|estimate_price_elasticity|list_models|monitor_forecasts)$/],
  ["reconcile", "Reconcile", /^(reconcile_forecast|compare_reconciliation)$/],
  ["optimize", "Optimize", /^(compute_inventory_policy|simulate_service_level|run_scenario|assess_disruption|scan_exceptions|list_exceptions|update_exception)$/],
  ["execute", "Execute", /^(draft_purchase_orders|validate_purchase_orders|approve_purchase_orders|send_documents|match_invoices|release_invoices|promise_orders|verify_serialization|write_back|register_partner|open_case|update_case|lake_publish_gold|partner_scorecards|network_overview|list_partners|list_cases|control_tower|plan_job|schedule_job|list_jobs|job_runs|run_job_now|pause_job|delete_job|generate_spark_job|check_job_code)$/],
  ["explain", "Explain", /^(present|visualize|draw_diagram|search_knowledge|add_knowledge|audit_trail|artifact_lineage|preview_artifact|list_artifacts)$/],
];
const RAIL = { run: {}, done: {}, failed: {} };
const stageOf = (tool) => (STAGES.find(([, , re]) => re.test(tool || "")) || [null])[0] || (/^run_(demo|playbook)$/.test(tool) ? "connect" : null);
function railReset() { RAIL.run = {}; RAIL.done = {}; RAIL.failed = {}; renderRail(); }
function railMark(tool, status) {
  const st = stageOf(tool);
  if (!st) return;
  if (status === "run") RAIL.run[st] = (RAIL.run[st] || 0) + 1;
  else {
    RAIL.run[st] = Math.max(0, (RAIL.run[st] || 0) - 1);
    if (status === "err") RAIL.failed[st] = true; else RAIL.done[st] = true;
  }
  renderRail();
}
function railSettle() { Object.keys(RAIL.run).forEach((k) => { if (RAIL.run[k]) RAIL.done[k] = true; }); RAIL.run = {}; renderRail(); }
function stageState(k) { return RAIL.run[k] ? "running" : RAIL.failed[k] && !RAIL.done[k] ? "failed" : RAIL.done[k] ? "done" : "idle"; }
function renderRail() {
  const el = $("#rail");
  if (!el) return;
  const states = STAGES.map(([k]) => stageState(k));
  const icon = { done: "✓", failed: "✕", running: "", idle: "" };
  el.innerHTML = STAGES.map(([k, name], i) => {
    const link = i === 0 ? "" : `<span class="rail-link ${states[i] === "running" ? "flow" : states[i] === "done" && states[i - 1] === "done" ? "done" : ""}"></span>`;
    return `${link}<span class="rnode ${states[i]}" title="${esc(name)}"><span class="rdot">${icon[states[i]]}</span>${esc(name)}</span>`;
  }).join("");
  window.dispatchEvent(new CustomEvent("tsh:rail", { detail: { states: Object.fromEntries(STAGES.map(([k], i) => [k, states[i]])), busy: UI.busy } }));
}
const label = (t) => TOOL_LABEL[t] || t.replace(/_/g, " ");

// ============================================================================================ markdown (escaped first)
function md(src) {
  const blocks = [];
  let s = String(src || "").replace(/```[a-z]*\n?([\s\S]*?)```/g, (_, code) => { blocks.push(`<pre class="code">${esc(code)}</pre>`); return `\u0000${blocks.length - 1}\u0000`; });
  const inline = (t) => esc(t)
    .replace(/`([^`]+)`/g, "<code>$1</code>")
    .replace(/\*\*([^*]+)\*\*/g, "<b>$1</b>")
    .replace(/(^|[^*])\*([^*\n]+)\*/g, "$1<i>$2</i>")
    .replace(/\[([^\]]+)\]\((https?:[^)\s]+)\)/g, '<a href="$2" target="_blank" rel="noopener">$1</a>');
  const lines = s.split("\n");
  const out = [];
  for (let i = 0; i < lines.length; i++) {
    const l = lines[i];
    if (/^\u0000\d+\u0000$/.test(l.trim())) { out.push(blocks[+l.trim().slice(1, -1)]); continue; }
    if (/^\s*\|.*\|\s*$/.test(l) && i + 1 < lines.length && /^\s*\|[\s:|-]+\|\s*$/.test(lines[i + 1])) {
      const isRow = (x) => /^\s*[|│┃｜├└┣┗](.*)[|│┃｜]\s*$/.test(x);
      const row = (x) => {
        const t = x.trim(), sub = /^[│┃｜├└┣┗]/.test(t);
        const cells = t.replace(/^[├└┣┗][─━-]*\s*/, "|").replace(/[│┃｜]/g, "|").replace(/^\||\|$/g, "").split("|").map((c) => c.trim());
        return { cells, sub };
      };
      const head = row(l).cells;
      i += 2;
      const rows = [];
      while (i < lines.length && isRow(lines[i])) rows.push(row(lines[i++]));
      i--;
      out.push(`<div class="tbl-wrap"><table class="tbl"><thead><tr>${head.map((h) => `<th>${inline(h)}</th>`).join("")}</tr></thead><tbody>${rows.map((r) => `<tr${r.sub ? ' class="sub"' : ""}>${r.cells.map((c) => `<td>${inline(c)}</td>`).join("")}</tr>`).join("")}</tbody></table></div>`);
      continue;
    }
    const h = l.match(/^(#{1,4})\s+(.*)$/);
    if (h) { out.push(`<div class="md-h${h[1].length}">${inline(h[2])}</div>`); continue; }
    if (/^\s*[-*•]\s+/.test(l)) {
      const items = [];
      while (i < lines.length && /^\s*[-*•]\s+/.test(lines[i])) items.push(`<li>${inline(lines[i++].replace(/^\s*[-*•]\s+/, ""))}</li>`);
      i--;
      out.push(`<ul>${items.join("")}</ul>`);
      continue;
    }
    if (/^\s*\d+[.)]\s+/.test(l)) {
      const items = [];
      while (i < lines.length && /^\s*\d+[.)]\s+/.test(lines[i])) items.push(`<li>${inline(lines[i++].replace(/^\s*\d+[.)]\s+/, ""))}</li>`);
      i--;
      out.push(`<ol>${items.join("")}</ol>`);
      continue;
    }
    if (/^\s*(---|\*\*\*)\s*$/.test(l)) { out.push("<hr>"); continue; }
    out.push(l.trim() ? `<p>${inline(l)}</p>` : "");
  }
  return out.join("");
}

// ============================================================================================ visual renderers
function card(title, caption, body, extraClass = "") {
  return `<div class="vcard ${extraClass}"><div class="vtitle">${esc(title)}</div>${caption ? `<div class="vcap">${esc(caption)}</div>` : ""}${body}</div>`;
}
let chartSeq = 0;
const chartDiv = (cls = "chart") => { const id = "c" + ++chartSeq; return { id, html: `<div id="${id}" class="${cls}"></div>` }; };
const after = (fn) => setTimeout(() => { try { fn(); } catch (err) { console.error(err); } }, 0);

function planKpis(r) {
  const ev = r.ensemble_vs_baseline || {}, inv = r.inventory || {}, sc = inv.status_counts || {}, slc = r.service_level_check || {}, ex = r.exceptions || {};
  return `<div class="kpis">
    ${kpi("Data quality", arrow(r.dq_score_before, r.dq_score_after), "score 0–100, before → after safe auto-fixes", "Each check is a plugin; fixes create a new dataset version with lineage.")}
    ${kpi("Forecast error (MASE)", `${fmt(ev.ensemble_mase)} <span class="arrow">vs</span> ${fmt(ev.baseline_mase)}`, ev.improvement_pct != null ? `ensemble ${fmt(ev.improvement_pct)}% better than seasonal naive` : "", "Mean Absolute Scaled Error on held-out backtest windows; below 1 beats a naive forecast.")}
    ${kpi("Coherence gap", arrow(r.coherence_gap_before, r.coherence_gap_after, { d: 1 }), "largest |parent − Σ children|, units", "After reconciliation every level adds up.")}
    ${kpi(`Forecast, ${r.horizon?.h ?? ""} periods`, fmt(r.forecast_total), `${fmt(r.horizon?.start)} → ${fmt(r.horizon?.end)}`)}
    ${kpi("Stock status", `${badge("stockout_risk", `${sc.stockout_risk || 0} at risk`)} ${badge("reorder_now", `${sc.reorder_now || 0} reorder`)}`, `${sc.ok || 0} ok · ${sc.overstock || 0} overstock`)}
    ${kpi("Orders recommended", fmt(inv.total_recommended_order_units), `${fmt(inv.total_order_value, { money: true })} · safety stock ${fmt(inv.total_safety_stock_units)}`)}
    ${kpi("Service level (simulated)", fmt(slc.mean_achieved_cycle_service_level, { pct: true }), `target ${fmt(slc.mean_target, { pct: true })}`, "Monte Carlo check of the inventory policy.")}
    ${kpi("Planning exceptions", fmt(ex.total), Object.entries(ex.open_by_severity || {}).map(([s, n]) => badge(s, `${n} ${s}`)).join(" "))}
  </div>`;
}

const VIEW_TITLES = { plan_summary: "Plan summary", forecast: "Forecast", model_leaderboard: "Model leaderboard", data_quality: "Data quality",
  reconciliation: "Reconciliation: before vs after", inventory: "Inventory policy", service_level: "Service level check", exceptions: "Planning exceptions",
  invoices: "Invoice matching", purchase_orders: "Purchase orders", suppliers: "Supplier scorecards", cases: "Work cases", customer_orders: "Customer orders" };

function renderPresent(s) {
  const t = VIEW_TITLES[s.view] || s.view;
  const cap = s.caption + (s.plan?.dataset ? ` (plan: ${s.plan.dataset})` : "");
  switch (s.view) {
    case "plan_summary": return card(t, cap, planKpis(s));
    case "forecast": {
      const c = chartDiv("chart tall");
      after(async () => {
        const d = await api(`/api/view/series/${encodeURIComponent(s.series)}`);
        const fc = d.forecast, bt = d.backtest, hist = d.history, capped = hist.filter((r) => r.outlier_capped);
        const tr = [
          { x: fc.map((r) => r.ds), y: fc.map((r) => r.q90), line: { width: 0 }, hoverinfo: "skip", showlegend: false, mode: "lines" },
          { x: fc.map((r) => r.ds), y: fc.map((r) => r.q10), fill: "tonexty", fillcolor: C.band, line: { width: 0 }, name: "80% interval", mode: "lines", customdata: fc.map((r) => r.q90), hovertemplate: "interval %{y:,.0f}–%{customdata:,.0f}<extra></extra>" },
          { x: hist.map((r) => r.ds), y: hist.map((r) => r.y), name: "actuals", mode: "lines", line: { color: C.s1, width: 2 }, hovertemplate: "actual %{y:,.0f}<extra></extra>" },
          { x: bt.map((r) => r.ds), y: bt.map((r) => r.yhat), name: "backtest", mode: "lines", line: { color: C.s3, width: 2, dash: "dot" }, hovertemplate: "backtest %{y:,.0f}<extra></extra>" },
          { x: fc.map((r) => r.ds), y: fc.map((r) => r.yhat), name: "forecast", mode: "lines+markers", line: { color: C.s2, width: 2 }, marker: { size: 6 }, hovertemplate: "forecast %{y:,.0f}<extra></extra>" },
        ];
        if (capped.length) tr.push({ x: capped.map((r) => r.ds), y: capped.map((r) => r.y_raw), name: "original (capped outlier)", mode: "markers", marker: { symbol: "x", size: 9, color: C.text } });
        if (d.anomalies.length) tr.push({ x: d.anomalies.map((r) => r.ds), y: d.anomalies.map((r) => r.value), name: "anomaly", mode: "markers", marker: { symbol: "circle-open", size: 13, line: { width: 2, color: C.ink } }, text: d.anomalies.map((r) => r.kind), hovertemplate: "anomaly: %{text}<extra></extra>" });
        plot(document.getElementById(c.id), tr, { yaxis: { title: "units" } });
      });
      const p = s.policy || {};
      return card(`${t}: ${s.series}`, `${s.demand_class ? s.demand_class + " demand · " : ""}actuals (blue), backtest on past weeks (dotted aqua), forecast with its 80% interval (orange).`,
        c.html + `<div class="kpis tight">${kpi("Status", badge(p.status))}${kpi("On hand", fmt(p.on_hand))}${kpi("Safety stock", fmt(p.safety_stock))}${kpi("Reorder point", fmt(p.reorder_point))}${kpi("Order now", fmt(p.recommended_order), fmt(p.order_value, { money: true }))}${kpi("Stockout", fmt(p.projected_stockout))}</div>`);
    }
    case "model_leaderboard": {
      const c = chartDiv("chart short");
      const rows = (s.models || []).slice().sort((a, b) => b.mase - a.mase);
      after(() => plot(document.getElementById(c.id), [{ type: "bar", orientation: "h", y: rows.map((r) => r.model), x: rows.map((r) => r.mase),
        marker: { color: rows.map((r) => (r.model === "Ensemble" ? C.s2 : r.model === s.baseline ? C.muted : C.s1)) }, hovertemplate: "%{y}: MASE %{x:.3f}<extra></extra>" }],
      { hovermode: "closest", margin: { l: 120, r: 10, t: 6, b: 34 }, xaxis: { title: "MASE (lower is better)" } }));
      const md_ = s.metrics || {};
      return card(t, `${cap} Ensemble in orange, the ${s.baseline} baseline in gray.`, c.html + table(s.models, [{ k: "rank", num: true }, { k: "model" },
        { k: "mase", num: true, tip: md_.mase }, { k: "wape", num: true, f: { pct: true }, tip: md_.wape }, { k: "bias", num: true, f: { pct: true }, tip: md_.bias }, { k: "coverage", num: true, f: { pct: true }, tip: md_.coverage }]));
    }
    case "data_quality":
      return card(t, cap, `<div class="kpis tight">${kpi("Score", arrow(s.score_before, s.score_after))}${kpi("Issues", arrow(s.issues_before, s.issues_after))}</div>` +
        table(s.issues, [{ k: "severity", badge: true }, { k: "family" }, { k: "code" }, { k: "message", fmt: (x) => `<span class="small">${esc(x)}</span>` }, { k: "series", num: true }, { k: "fix" },
          { k: "auto_fixed", label: "auto-fixed", fmt: (x) => (x ? badge("ok", "yes") : badge("info", "manual")) }]));
    case "reconciliation": {
      const c = chartDiv("chart short"), c2 = chartDiv("chart short");
      const tl = s.totals_by_level || [];
      after(async () => {
        plot(document.getElementById(c.id), [{ type: "bar", name: "before", x: tl.map((r) => r.level), y: tl.map((r) => r.base), marker: { color: C.s1 } },
          { type: "bar", name: "after", x: tl.map((r) => r.level), y: tl.map((r) => r.reconciled), marker: { color: C.s2 } }], { barmode: "group", bargap: 0.3, bargroupgap: 0.08, yaxis: { title: "units over horizon" } });
        const d = await api("/api/view/reconcile?node=Total");
        plot(document.getElementById(c2.id), [
          { x: d.history.map((r) => r.ds), y: d.history.map((r) => r.y), name: "history", mode: "lines", line: { color: C.s1, width: 2 } },
          { x: d.series.map((r) => r.ds), y: d.series.map((r) => r.base), name: "before (own forecast)", mode: "lines", line: { color: C.text, width: 2, dash: "dash" } },
          { x: d.series.map((r) => r.ds), y: d.series.map((r) => r.reconciled), name: "after (reconciled)", mode: "lines+markers", line: { color: C.s2, width: 2 } }], { yaxis: { title: "Total units" } });
      });
      return card(t, `${s.method}: ${s.method_description || ""} Largest gap ${fmt(s.gap_before, { d: 1 })} → ${fmt(s.gap_after, { d: 1 })} units.`,
        `<div class="grid2"><div><div class="sub-h">Total by level (before blue, after orange)</div>${c.html}</div><div><div class="sub-h">Total: history and forecast</div>${c2.html}</div></div>` +
        `<div class="sub-h">Largest gaps before reconciliation</div>` + table(s.largest_gaps_before, [{ k: "level" }, { k: "parent" }, { k: "parent_total", num: true, label: "parent forecast" }, { k: "children_total", num: true, label: "Σ children" }, { k: "gap", num: true }, { k: "rel_gap", num: true, label: "gap %", f: { pct: true } }]));
    }
    case "inventory": {
      const sm = s.summary || {}, sc = sm.status_counts || {};
      return card(t, cap, `<div class="kpis tight">${kpi("Stockout risk", badge("stockout_risk", String(sc.stockout_risk || 0)))}${kpi("Reorder now", badge("reorder_now", String(sc.reorder_now || 0)))}${kpi("OK / overstock", `${badge("ok", String(sc.ok || 0))} ${badge("overstock", String(sc.overstock || 0))}`)}${kpi("Order value", fmt(sm.total_order_value, { money: true }), `${fmt(sm.total_recommended_order_units)} units`)}</div>` +
        table(s.rows, [{ k: "unique_id", label: "item-location", fmt: (x) => `<span class="mono">${esc(x)}</span>` }, { k: "status", badge: true }, { k: "on_hand", num: true, label: "on hand" }, { k: "safety_stock", num: true, label: "safety stock" },
          { k: "reorder_point", num: true, label: "reorder pt" }, { k: "recommended_order", num: true, label: "order" }, { k: "order_value", num: true, label: "value", f: { money: true } }, { k: "weeks_of_cover", num: true, label: "cover" }, { k: "projected_stockout", label: "stockout" }]) +
        `<div class="muted small">${s.matching_rows} item-locations match</div>`);
    }
    case "service_level": {
      const c = chartDiv("chart short");
      after(async () => {
        const v = await api("/api/view/plan");
        const sim = v.simulation.slice().sort((a, b) => a.achieved_cycle_service_level - b.achieved_cycle_service_level);
        plot(document.getElementById(c.id), [{ x: sim.map((r, i) => i), y: sim.map((r) => r.achieved_cycle_service_level), mode: "markers", name: "achieved", marker: { color: C.s1, size: 7 },
          error_y: { type: "data", symmetric: false, array: sim.map((r) => r.csl_p95 - r.achieved_cycle_service_level), arrayminus: sim.map((r) => r.achieved_cycle_service_level - r.csl_p05), color: C.axis, thickness: 1 },
          text: sim.map((r) => r.unique_id), hovertemplate: "%{text}: %{y:.1%}<extra></extra>" },
        { x: [0, sim.length - 1], y: [s.check?.mean_target, s.check?.mean_target], mode: "lines", name: "target", line: { color: C.s2, dash: "dash", width: 2 }, hoverinfo: "skip" }],
        { hovermode: "closest", xaxis: { showticklabels: false, title: "series, sorted" }, yaxis: { tickformat: ".0%", rangemode: "normal" } });
      });
      return card(t, `${cap} Mean achieved ${fmt(s.check?.mean_achieved_cycle_service_level, { pct: true })} vs target ${fmt(s.check?.mean_target, { pct: true })}.`, c.html + table(s.worst, autoCols(s.worst || [])));
    }
    case "exceptions":
      return card(t, cap, table(s.items, [{ k: "severity", badge: true }, { k: "kind" }, { k: "series", fmt: (x) => `<span class="mono">${esc(x || "—")}</span>` }, { k: "title", fmt: (x) => `<span class="small">${esc(x)}</span>` }, { k: "suggested_action", label: "suggested action", fmt: (x) => `<span class="small muted">${esc(x)}</span>` }]));
    case "invoices":
      return card(t, cap, `<div class="row">${Object.entries(s.by_decision || {}).map(([k, n]) => badge(k, `${n} ${k.replace(/_/g, " ")}`)).join(" ")} <span class="muted small">amount at risk ${fmt(s.amount_at_risk, { money: true })}</span></div>` +
        table(s.invoices, [{ k: "invoice" }, { k: "supplier" }, { k: "po" }, { k: "amount", num: true, f: { money: true } }, { k: "decision", badge: true }, { k: "amount_at_risk", num: true, label: "at risk", f: { money: true } }, { k: "why", fmt: (x) => esc((x || []).join(", ")) }]));
    case "purchase_orders":
      return card(t, `${cap} ${s.count} POs worth ${fmt(s.value, { money: true })}.`, table(s.pos, [{ k: "po" }, { k: "supplier" }, { k: "lines", num: true }, { k: "value", num: true, f: { money: true } }, { k: "status", badge: true }, { k: "checks", badge: true }, { k: "findings", fmt: (x) => esc((x || []).join(", ")) }]));
    case "suppliers": return renderScorecards(s.suppliers || [], cap);
    case "cases":
      return card(t, cap, table(s.cases, [{ k: "priority", badge: true }, { k: "type" }, { k: "title", fmt: (x) => `<span class="small">${esc(x)}</span>` }, { k: "status", badge: true }, { k: "sla", badge: true }, { k: "partner" }, { k: "assignee" }]));
    case "customer_orders":
      return card(t, cap, `<div class="sub-h">Orders</div>${autoTable(s.orders)}<div class="sub-h">Acknowledgements we sent</div>${autoTable(s.acks)}`);
    default: return card(t, cap, `<pre class="code">${esc(JSON.stringify(s, null, 2))}</pre>`);
  }
}

function renderScorecards(sc, cap) {
  const c = chartDiv("chart short");
  const names = sc.map((x) => x.partner);
  after(() => plot(document.getElementById(c.id), [["on_time", "on time", C.s1], ["in_full", "in full", C.s3], ["otif", "OTIF", C.s2]].map(([k, n, col]) =>
    ({ type: "bar", name: n, x: names, y: sc.map((x) => x[k]), marker: { color: col }, hovertemplate: `${n} %{y:.0%}<extra></extra>` })), { barmode: "group", bargap: 0.3, bargroupgap: 0.08, yaxis: { tickformat: ".0%", range: [0, 1] } }));
  return card("Supplier scorecards", cap || "Measured from POs, acknowledgements, ASNs, receipts and invoices.", c.html + table(sc, [{ k: "partner" }, { k: "name" }, { k: "score", num: true }, { k: "tier", badge: true },
    { k: "otif", num: true, f: { pct: true, d: 0 } }, { k: "on_time", num: true, f: { pct: true, d: 0 } }, { k: "in_full", num: true, f: { pct: true, d: 0 } }, { k: "lead_time_mean_days", num: true, label: "lead time (d)" }, { k: "contract_lead_time_days", num: true, label: "contract (d)" }]));
}

// 3D charts (surface, scatter3d) need WebGL; without it they fall back to a flat view that says so
const HAS_WEBGL = (() => { try { const c = document.createElement("canvas"); return !!(c.getContext("webgl") || c.getContext("experimental-webgl")); } catch { return false; } })();
const REDUCED = window.matchMedia ? window.matchMedia("(prefers-reduced-motion: reduce)").matches : false;
function tickIdx(n, max = 7) { const step = Math.max(1, Math.ceil(n / max)); return Array.from({ length: n }, (_, i) => i).filter((i) => i % step === 0); }
function render3d(s, rows, el) {
  const ys = s.y || [], y0 = ys[0], y1 = ys[1];
  const axis = (title, extra = {}) => ({ title: { text: title || "", font: { size: 11 } }, gridcolor: C.grid, zerolinecolor: C.axis, showbackground: true, backgroundcolor: C.scene, tickfont: { size: 10 }, ...extra });
  let traces, scene;
  if (s.chart === "surface") {
    const xs = [...new Set(rows.map((r) => r[s.x]))].sort(), gs = [...new Set(rows.map((r) => r[s.color]))].sort();
    const cell = new Map(rows.map((r) => [`${r[s.x]}\u0001${r[s.color]}`, r[y0]]));
    const z = gs.map((g) => xs.map((x) => cell.get(`${x}\u0001${g}`) ?? null));
    const txt = gs.map((g) => xs.map((x) => `${g} · ${fmt(x)}`));
    const xt = tickIdx(xs.length), gt = tickIdx(gs.length, 12);
    traces = [{ type: "surface", x: xs.map((_, i) => i), y: gs.map((_, i) => i), z, text: txt, hovertemplate: "%{text}<br>" + esc(y0) + ": %{z:,.1f}<extra></extra>",
      colorscale: C.seq, showscale: true, colorbar: { thickness: 10, len: 0.6, tickfont: { size: 10 }, outlinewidth: 0 },
      contours: { z: { show: true, usecolormap: true, highlightcolor: C.ink, project: { z: true } } }, lighting: { ambient: 0.75, diffuse: 0.6, specular: 0.15, roughness: 0.6 } }];
    scene = { xaxis: axis(s.x, { tickvals: xt, ticktext: xt.map((i) => fmt(xs[i]).slice(0, 10)) }), yaxis: axis(s.color, { tickvals: gt, ticktext: gt.map((i) => String(gs[i])) }),
      zaxis: axis(`${s.agg && s.agg !== "sum" ? s.agg + " " : ""}${y0}`), aspectmode: "manual", aspectratio: { x: 1.7, y: 1, z: 0.65 } };
  } else {
    const groups = s.color ? [...new Set(rows.map((r) => r[s.color]))].sort() : [null];
    traces = groups.map((g, i) => {
      const rs = g == null ? rows : rows.filter((r) => r[s.color] === g);
      return { type: "scatter3d", mode: "markers", name: g == null ? `${y0} × ${y1}` : String(g), x: rs.map((r) => r[s.x]), y: rs.map((r) => r[y0]), z: rs.map((r) => r[y1]),
        text: rs.map((r) => r.unique_id || r[s.x]), hovertemplate: `%{text}<br>${esc(s.x)}: %{x:,.2f}<br>${esc(y0)}: %{y:,.2f}<br>${esc(y1)}: %{z:,.2f}<extra></extra>`,
        marker: { size: 4.5, color: PALETTE[i % PALETTE.length], opacity: 0.88, line: { color: C.surface, width: 0.6 } } };
    });
    scene = { xaxis: axis(s.x), yaxis: axis(y0), zaxis: axis(y1), aspectmode: "cube" };
  }
  // the intro turn ends on a three-quarter view, slightly above, with the long (time) axis across the card
  const r = 2.05, aEnd = -Math.PI / 4 - 0.25, aStart = aEnd - 0.8, ez = 0.95;
  const eyeAt = (a) => ({ x: r * Math.cos(a), y: r * Math.sin(a), z: ez });
  scene.camera = { eye: eyeAt(REDUCED ? aEnd : aStart) };
  const layout = { margin: { l: 0, r: 0, t: 6, b: 0 }, paper_bgcolor: "rgba(0,0,0,0)", font: { family: getComputedStyle(document.documentElement).fontFamily, size: 11, color: C.text },
    legend: { orientation: "h", y: 1.04, x: 0 }, showlegend: s.chart === "scatter3d" && !!s.color, scene, hoverlabel: C.hover };
  Plotly.react(el, traces, layout, { displaylogo: false, responsive: true }).then(() => {
    if (REDUCED || !el.isConnected) return;
    // one slow turn on arrival so the depth reads, then it is the user's to rotate
    const t0 = performance.now();
    const step = (t) => {
      const k = Math.min(1, (t - t0) / 2400), e = 1 - Math.pow(1 - k, 3);
      if (!el.isConnected || el._touched) return;
      Plotly.relayout(el, { "scene.camera.eye": eyeAt(aStart + e * (aEnd - aStart)) });
      if (k < 1) requestAnimationFrame(step);
    };
    el.addEventListener("pointerdown", () => (el._touched = true), { once: true });
    requestAnimationFrame(step);
  });
}

// any chart from `visualize`
function renderChart(s) {
  const rows = s.data || [];
  if (s.chart === "table") return card(s.title, s.caption, autoTable(rows, { height: 420 }));
  const is3d = s.chart === "surface" || s.chart === "scatter3d";
  if (is3d && HAS_WEBGL) {
    const c3 = chartDiv("chart chart3d");
    after(() => render3d(s, rows, document.getElementById(c3.id)));
    const stats = Object.entries(s.stats || {}).map(([k, v]) => `${k}: ${v.total != null ? `total ${fmt(v.total)}, ` : ""}mean ${fmt(v.mean)}`).join(" · ");
    return card(s.title, s.caption, `<div class="c3-hint">3D · drag to rotate, scroll to zoom</div>` + c3.html + `<div class="vfoot">source <span class="mono">${esc(s.source)}</span> · ${s.rows} points${stats ? " · " + esc(stats) : ""} <a href="javascript:void(0)" class="tview">table view</a></div><div class="tview-body" hidden>${autoTable(rows, { height: 300 })}</div>`);
  }
  if (is3d) { // no WebGL: the same numbers, flat, and the card says why
    const note = "Flat view: 3D needs WebGL, which this browser has turned off. ";
    return renderChart(s.chart === "surface" ? { ...s, chart: "heatmap", caption: note + (s.caption || "") }
      : { ...s, chart: "scatter", y: [s.y[0]], caption: note + `Showing ${s.x} vs ${s.y[0]}; ${s.y[1]} is in the table view. ` + (s.caption || "") });
  }
  const c = chartDiv(s.chart === "heatmap" ? "chart tall" : "chart");
  const ys = s.y || [];
  const y0 = ys[0];
  const groups = s.color ? [...new Set(rows.map((r) => r[s.color]))].sort() : null;
  const colorOf = (i) => PALETTE[i % PALETTE.length];
  after(() => {
    const el = document.getElementById(c.id);
    let traces = [], layout = {};
    const series = groups ? groups.map((g, i) => ({ name: String(g), rows: rows.filter((r) => r[s.color] === g), color: colorOf(i), y: y0 }))
      : ys.map((y, i) => ({ name: y, rows, color: colorOf(i), y }));
    if (["line", "area", "scatter"].includes(s.chart)) {
      traces = series.map((g) => ({ x: g.rows.map((r) => r[s.x]), y: g.rows.map((r) => r[g.y]), name: g.name, mode: s.chart === "scatter" ? "markers" : "lines",
        line: { color: g.color, width: 2 }, marker: { color: g.color, size: 8 }, fill: s.chart === "area" ? "tozeroy" : undefined, type: "scatter" }));
      if (s.chart === "scatter") layout.hovermode = "closest";
    } else if (["bar", "hbar", "stacked_bar"].includes(s.chart)) {
      const h = s.chart === "hbar";
      traces = series.map((g) => ({ type: "bar", name: g.name, orientation: h ? "h" : "v", x: g.rows.map((r) => (h ? r[g.y] : r[s.x])), y: g.rows.map((r) => (h ? r[s.x] : r[g.y])), marker: { color: g.color } }));
      layout = { barmode: s.chart === "stacked_bar" ? "stack" : "group", bargap: 0.25, bargroupgap: 0.06, hovermode: "closest" };
      if (h) layout.margin = { l: 140, r: 16, t: 8, b: 40 };
    } else if (s.chart === "histogram") {
      traces = series.map((g) => ({ type: "histogram", name: g.name, x: g.rows.map((r) => r[g.y]), marker: { color: g.color }, opacity: groups ? 0.6 : 1 }));
      layout = { barmode: "overlay", hovermode: "closest" };
    } else if (s.chart === "box") {
      const by = s.x || s.color;
      const cats = by ? [...new Set(rows.map((r) => r[by]))] : [null];
      traces = cats.map((cat, i) => ({ type: "box", name: cat == null ? y0 : String(cat), y: rows.filter((r) => cat == null || r[by] === cat).map((r) => r[y0]), marker: { color: colorOf(i) }, boxpoints: false }));
      layout = { showlegend: false, hovermode: "closest" };
    } else if (s.chart === "heatmap") {
      const xs = [...new Set(rows.map((r) => r[s.x]))], gs = [...new Set(rows.map((r) => r[s.color]))];
      const z = gs.map((g) => xs.map((x) => rows.find((r) => r[s.x] === x && r[s.color] === g)?.[y0] ?? null));
      traces = [{ type: "heatmap", x: xs, y: gs.map(String), z, colorscale: C.seq, hovertemplate: `%{y} · %{x}: %{z:,.1f}<extra></extra>` }];
      layout = { hovermode: "closest", margin: { l: 140, r: 16, t: 8, b: 40 } };
    } else if (s.chart === "pie") {
      traces = [{ type: "pie", labels: rows.map((r) => r[s.x]), values: rows.map((r) => r[y0]), hole: 0.45, marker: { colors: rows.map((_, i) => colorOf(i)), line: { color: C.surface, width: 2 } }, sort: false }];
      layout = { hovermode: "closest" };
    }
    layout.yaxis = { title: ["hbar", "heatmap", "box"].includes(s.chart) ? undefined : (ys.length === 1 ? `${s.agg && s.agg !== "sum" ? s.agg + " " : ""}${y0}` : undefined), ...(layout.yaxis || {}) };
    layout.xaxis = { title: s.chart === "hbar" ? y0 : s.x, ...(layout.xaxis || {}) };
    plot(el, traces, layout);
  });
  const stats = Object.entries(s.stats || {}).map(([k, v]) => `${k}: ${v.total != null ? `total ${fmt(v.total)}, ` : ""}mean ${fmt(v.mean)}`).join(" · ");
  return card(s.title, s.caption, c.html + `<div class="vfoot">source <span class="mono">${esc(s.source)}</span> · ${s.rows} points${stats ? " · " + esc(stats) : ""} <a href="javascript:void(0)" class="tview">table view</a></div><div class="tview-body" hidden>${autoTable(rows, { height: 300 })}</div>`);
}

// diagrams: layered layout (longest path), SVG boxes + curved connectors. A two-way pair (PO out, invoice back) is one
// connector with arrowheads at both ends and a label per direction; the node listed first in `nodes` is upstream.
function renderDiagram(s) {
  const nodes = s.nodes || [];
  const id = Object.fromEntries(nodes.map((n, i) => [n.id, i]));
  const links = [], byPair = {};
  (s.edges || []).forEach((e) => {
    if (!(e.from in id) || !(e.to in id) || e.from === e.to) return;
    const a = id[e.from], b = id[e.to], key = Math.min(a, b) + ":" + Math.max(a, b);
    let L = byPair[key];
    if (!L) { L = byPair[key] = { u: a, v: b, fwd: [], back: [] }; links.push(L); }
    (a === L.u ? L.fwd : L.back).push(e.label || "");
  });
  links.forEach((L) => { if (L.fwd.length && L.back.length && L.u > L.v) { [L.u, L.v] = [L.v, L.u]; [L.fwd, L.back] = [L.back, L.fwd]; } });
  const out = nodes.map(() => []), inn = nodes.map(() => []);
  links.forEach((L) => { out[L.u].push(L.v); inn[L.v].push(L.u); });
  // longest-path layering; DFS in node order, back edges ignored (cycles)
  const state = nodes.map(() => 0), order = [];
  const visit = (u) => { state[u] = 1; out[u].forEach((v) => { if (state[v] === 0) visit(v); }); state[u] = 2; order.push(u); };
  nodes.forEach((_, i) => { if (state[i] === 0) visit(i); });
  order.reverse();
  const pos = Object.fromEntries(order.map((u, i) => [u, i]));
  const layer = nodes.map(() => 0);
  order.forEach((u) => out[u].forEach((v) => { if (pos[v] > pos[u]) layer[v] = Math.max(layer[v], layer[u] + 1); }));
  const NL = Math.max(0, ...layer) + 1;
  const cols = Array.from({ length: NL }, () => []);
  nodes.forEach((_, u) => cols[layer[u]].push(u)); // node order within a layer, then barycenter
  for (let k = 1; k < NL; k++) {
    const idx = Object.fromEntries(cols[k - 1].map((u, i) => [u, i]));
    const bc = (u) => { const ps = inn[u].concat(out[u]).filter((x) => x in idx).map((x) => idx[x]); return ps.length ? ps.reduce((p, q) => p + q, 0) / ps.length : 1e9; };
    cols[k] = cols[k].map((u, i) => [u, bc(u), i]).sort((a, b) => (a[1] - b[1]) || (a[2] - b[2])).map((x) => x[0]);
  }
  const join = (xs) => xs.filter(Boolean).join(" · ");
  const short = (t) => (t.length > 42 ? t.slice(0, 41) + "…" : t);
  const twoWay = links.some((L) => join(L.fwd) && join(L.back));
  const maxLab = Math.max(0, ...links.flatMap((L) => [short(join(L.fwd)).length, short(join(L.back)).length]));
  const LR = s.direction !== "TB";
  const W = 172, H = 56;
  const GX = LR ? Math.max(90, Math.min(310, (maxLab + 2) * 6.3 + 40)) : (maxLab ? Math.max(40, Math.min(220, (maxLab + 2) * 6.3 - W + 60)) : 36);
  const GY = LR ? (twoWay ? 52 : maxLab ? 34 : 26) : (twoWay ? 90 : 70);
  const maxN = Math.max(...cols.map((c) => c.length));
  const xy = {};
  cols.forEach((c, k) => c.forEach((u, i) => {
    const off = ((maxN - c.length) * (LR ? H + GY : W + GX)) / 2;
    xy[u] = LR ? { x: 20 + k * (W + GX), y: 24 + off + i * (H + GY) } : { x: 20 + off + i * (W + GX), y: 24 + k * (H + GY) };
  }));
  const bows = links.some((L) => Math.abs(layer[L.v] - layer[L.u]) > 1);
  const width = (LR ? 40 + NL * (W + GX) - GX : 40 + maxN * (W + GX) - GX) + (!LR && bows ? W * 0.85 + 40 : 0);
  const height = (LR ? 48 + maxN * (H + GY) - GY : 48 + NL * (H + GY) - GY) + 40 + (LR && bows ? H + GY : 0);
  const kinds = [...new Set(nodes.map((n) => n.kind || ""))];
  const FILL = C.fill;
  const wrap = (t) => {
    const lines = [];
    String(t).split(/\n/).forEach((para) => {
      let cur = "";
      para.split(/\s+/).filter(Boolean).forEach((w) => { if ((cur + " " + w).trim().length > 22 && cur) { lines.push(cur); cur = w; } else cur = (cur + " " + w).trim(); });
      if (cur) lines.push(cur);
    });
    return lines.length > 3 ? [...lines.slice(0, 2), lines.slice(2).join(" ").slice(0, 22) + "…"] : lines;
  };
  const labelBox = (t, cx, cy) => `<g><title>${esc(t)}</title><rect x="${cx - short(t).length * 3.15 - 6}" y="${cy - 9}" width="${short(t).length * 6.3 + 12}" height="17" rx="4" fill="${C.surface}" stroke="${C.axis}"/><text x="${cx}" y="${cy + 3.5}" text-anchor="middle" class="elab">${esc(short(t))}</text></g>`;
  const deg = nodes.map((_, i) => out[i].length + inn[i].length);
  const bez = (p, t) => { const m = 1 - t; return [0, 1].map((k) => m * m * m * p[0][k] + 3 * m * m * t * p[1][k] + 3 * m * t * t * p[2][k] + t * t * t * p[3][k]); };
  const paths = [], labels = [];
  links.forEach((L) => {
    const a = xy[L.u], b = xy[L.v], span = Math.abs(layer[L.v] - layer[L.u]);
    let P; // cubic bezier control points
    if (LR) {
      if (b.x <= a.x) { const dy = Math.max(a.y, b.y) + H + 46; P = [[a.x + W / 2, a.y + H], [a.x + W / 2, dy], [b.x + W / 2, dy], [b.x + W / 2, b.y + H]]; }
      else {
        const x1 = a.x + W, y1 = a.y + H / 2, x2 = b.x, y2 = b.y + H / 2, m = (x1 + x2) / 2;
        // an edge that skips layers bows out so it does not cross the boxes in between
        const bow = span > 1 && Math.abs(y1 - y2) < H ? H + GY / 2 : 0;
        P = [[x1, y1], [m, y1 + bow], [m, y2 + bow], [x2, y2]];
      }
    } else if (b.y <= a.y) { const dx = Math.max(a.x, b.x) + W + 60; P = [[a.x + W, a.y + H / 2], [dx, a.y + H / 2], [dx, b.y + H / 2], [b.x + W, b.y + H / 2]]; }
    else {
      const x1 = a.x + W / 2, y1 = a.y + H, x2 = b.x + W / 2, y2 = b.y, m = (y1 + y2) / 2;
      const bow = span > 1 && Math.abs(x1 - x2) < W ? W * 0.85 : 0;
      P = span > 1 && bow ? [[x1, y1], [x1 + bow, y1 + GY], [x2 + bow, y2 - GY], [x2, y2]] : [[x1, y1], [x1, m], [x2, m], [x2, y2]];
    }
    const d = `M${P[0]} C${P[1]} ${P[2]} ${P[3]}`;
    // labels sit nearer the less-connected end, where fanned-out lines are far apart
    const t = deg[L.u] > deg[L.v] ? 0.68 : deg[L.u] < deg[L.v] ? 0.32 : 0.5;
    let [mx, my] = bez(P, t);
    const f = join(L.fwd), bk = join(L.back);
    const half = Math.max(short((LR ? "→ " : "") + f).length, short((LR ? "← " : "") + bk).length) * 3.15 + 8;
    const clamp = (v, lo, hi) => (lo <= hi ? Math.min(Math.max(v, lo), hi) : (lo + hi) / 2);
    if (LR && b.x > a.x) mx = clamp(mx, a.x + W + half + 4, b.x - half - 4); // keep labels in the gap, off the boxes
    if (!LR && b.y > a.y) my = clamp(my, a.y + H + (f && bk ? 22 : 12), b.y - (f && bk ? 22 : 12));
    paths.push(`<path d="${d}" class="edge"${L.fwd.length ? ' marker-end="url(#arr)"' : ""}${L.back.length ? ' marker-start="url(#arr)"' : ""}/>`);
    if (f && bk) labels.push(labelBox((LR ? "→ " : "↓ ") + f, mx, my - 10), labelBox((LR ? "← " : "↑ ") + bk, mx, my + 10));
    else if (f || bk) labels.push(labelBox(f || bk, mx, my));
  });
  const nodeSvg = nodes.map((n, i) => {
    const p = xy[i], k = kinds.indexOf(n.kind || ""), lines = wrap(n.label || n.id);
    return `<g><rect x="${p.x}" y="${p.y}" width="${W}" height="${H}" rx="9" fill="${FILL[k % 8]}" stroke="${PALETTE[k % 8]}" stroke-width="1.5"/>` +
      lines.map((l, j) => `<text x="${p.x + W / 2}" y="${p.y + H / 2 + (j - (lines.length - 1) / 2) * 14 + 4}" text-anchor="middle" class="nlab${j ? " sub" : ""}">${esc(l)}</text>`).join("") + `</g>`;
  }).join("");
  const legend = kinds.filter(Boolean).length > 1 ? `<div class="dlegend">${kinds.map((k, i) => (k ? `<span><i style="background:${FILL[i % 8]};border-color:${PALETTE[i % 8]}"></i>${esc(k)}</span>` : "")).join("")}</div>` : "";
  return card(s.title, s.caption, `${legend}<div class="diagram"><svg viewBox="0 0 ${width} ${height}" style="width:100%;max-width:${width}px;height:auto" xmlns="http://www.w3.org/2000/svg">
    <defs><marker id="arr" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" orient="auto-start-reverse"><path d="M0,0 L10,5 L0,10 z" fill="${C.text}"/></marker></defs>${paths.join("")}${nodeSvg}${labels.join("")}</svg></div>`);
}

// ============================================================================================ scheduler + data engineering
const when = (iso) => { if (!iso) return "—"; const d = new Date(iso); return isNaN(d) ? esc(iso) : d.toLocaleString(undefined, { weekday: "short", month: "short", day: "numeric", hour: "2-digit", minute: "2-digit" }); };
const link = (url, text) => (url ? `<a href="${esc(url)}" target="_blank" rel="noopener">${esc(text || "open")}</a>` : "");
function codeBlock(text, title) {
  const id = "cb" + Math.random().toString(36).slice(2, 8);
  after(() => document.getElementById(id)?.addEventListener("click", () => { navigator.clipboard?.writeText(text).then(() => toast("Copied")); }));
  return `<div class="codebox">${title ? `<div class="cb-h"><span class="mono small">${esc(title)}</span><button class="ghost small" id="${id}">Copy</button></div>` : ""}<pre class="code">${esc(text)}</pre></div>`;
}
function jobKpis(j) {
  const last = j.last_run;
  return `<div class="kpis tight">${kpi("When", esc(j.when || "—"), j.enabled === false ? badge("paused", "paused") : (j.next_runs || []).length ? `next ${when(j.next_runs[0])}` : "")}${kpi("Runs on", esc(j.target_label || j.target), j.remote?.url ? link(j.remote.url, "open in Databricks ↗") : "")}${kpi("What", `<span class="small">${esc(j.what || "")}</span>`)}${kpi("Last run", last ? badge(last.status) : "never", last ? `${when(last.started)}${last.seconds != null ? ` · ${fmt(last.seconds)} s` : ""}` : "")}</div>`;
}
function runsTable(runs) {
  return table(runs || [], [{ k: "started", label: "started", fmt: (v) => when(v) }, { k: "trigger" }, { k: "status", badge: true }, { k: "seconds", num: true, label: "seconds" },
    { k: (r) => (r.tools ? `${r.tools.calls}${r.tools.failed ? ` · ${r.tools.failed} failed` : ""}` : ""), label: "tool calls", fmt: (v) => `<span class="small${/failed/.test(v) ? " bad-t" : ""}">${esc(v)}</span>` },
    { k: "incident_id", label: "incident", fmt: (v) => (v ? `<a data-inc="${esc(v)}">${esc(v)}</a>` : "") },
    { k: (r) => r.error || (r.result ? Object.entries(r.result).filter(([k]) => k !== "output_tail").slice(0, 4).map(([k, v]) => `${k}: ${typeof v === "object" ? JSON.stringify(v) : v}`).join(" · ") : ""), label: "result / error", fmt: (v) => `<span class="small">${esc(String(v || "").slice(0, 220))}</span>` },
    { k: "url", label: "", fmt: (v) => link(v, "run ↗") }], { emptyText: "no runs yet" });
}
const JOB_VIEWS = {
  job_plan(s) {
    const j = s.job || {}, d = s.deploy || {};
    const probs = (s.problems || []).length ? `<div class="sub-h">Fix before saving</div><ul class="probs">${s.problems.map((p) => `<li>${badge("error", "fix")} ${esc(p)}</li>`).join("")}</ul>` : "";
    const sec = d.secrets?.keys?.length ? `<div class="sub-h">Secrets the job reads on Databricks (scope ${esc(d.secrets.scope || "?")})</div>${codeBlock(d.secrets.how.join("\n"), "run once with the Databricks CLI")}` : "";
    const dbx = d.job_settings ? `<details class="steps-d"><summary>Databricks job definition</summary>${codeBlock(JSON.stringify(d.job_settings, null, 2), "Jobs API 2.1 settings")}</details>
      <details class="steps-d"><summary>Entry script · ${esc(d.entry_script?.path || "")}</summary>${codeBlock(d.entry_script?.text || "", d.entry_script?.path)}</details>` : "";
    const facts = [d.runs_in && `runs in ${d.runs_in}`, d.package && `package: ${d.package}`, d.approvals, d.code_runs_as && `code runs as ${d.code_runs_as}`, d.existing_job && `updates ${d.existing_job}`].filter(Boolean);
    return card(`Schedule preview · ${j.name || ""}`, s.ok ? "Nothing is saved yet. Say “schedule it” to save it (it asks for your approval); runs then happen on their own." : "This schedule cannot be saved yet.",
      `${jobKpis(j)}${(j.next_runs || []).length ? `<div class="row small muted">next runs: ${j.next_runs.map(when).join(" · ")}</div>` : ""}${probs}${facts.length ? `<ul class="facts small">${facts.map((f) => `<li>${esc(f)}</li>`).join("")}</ul>` : ""}${sec}${dbx}`, s.ok ? "" : "vcard-warn");
  },
  job(s) {
    const j = s.job || {};
    return card(`${j.enabled === false ? "Paused" : "Scheduled"} · ${j.name || ""}`, j.target === "databricks" ? "Deployed as a Databricks Job: it runs on its schedule even when this harness is off." : "Runs inside this harness while it is serving.",
      jobKpis(j) + ((j.runs || []).length ? `<div class="sub-h">Recent runs</div>${runsTable(j.runs)}` : ""));
  },
  jobs(s) {
    const jobs = s.jobs || [];
    return card(`Scheduled jobs (${jobs.length})`, `Local jobs run in this harness (${esc(s.local_runner || "off")}); Databricks jobs run in your workspace.`,
      table(jobs, [{ k: "name", fmt: (v, r) => `<b>${esc(v)}</b><div class="small muted">${esc(r.what || "")}</div>` }, { k: "when", fmt: (v, r) => `${esc(v || "")}${r.enabled === false ? " " + badge("paused", "paused") : ""}` },
        { k: "target_label", label: "runs on", fmt: (v, r) => `${esc(v || r.target)}${r.remote?.url ? " " + link(r.remote.url, "↗") : ""}` },
        { k: (r) => (r.next_runs || [])[0], label: "next run", fmt: (v) => when(v) }, { k: (r) => r.last_run?.status || "never", label: "last run", fmt: (v) => (v === "never" ? `<span class="muted small">never</span>` : badge(v)) }],
      { emptyText: "no jobs yet: ask me to schedule a playbook, a tool or a Spark job" }));
  },
  job_runs(s) { return card(`Runs · ${s.job?.name || ""}`, s.job?.target === "databricks" ? "From the Databricks Jobs API; links open each run in the workspace." : "From this harness' run log.", runsTable(s.runs)); },
  job_run(s) {
    const r = s.run || {};
    return card(`Run ${r.status === "submitted" ? "started" : r.status || ""} · ${r.job_id || ""}`, r.url ? "Triggered on Databricks." : "",
      `<div class="row">${badge(r.status)} ${r.seconds != null ? `<span class="small muted">${fmt(r.seconds)} s</span>` : ""} ${link(r.url, "open the run ↗")}</div>${r.error ? `<div class="small" style="margin-top:6px">${badge("error", "error")} ${esc(r.error)}</div>` : ""}${r.result?.output_tail ? codeBlock(r.result.output_tail, "output") : ""}`);
  },
  dataeng_diagnosis(s) {
    const L = s.layout || {}, sh = s.shuffle || {};
    const k = (s.keys || [])[0];
    const hotKey = (s.findings || []).find((f) => f.issue === "hot_key")?.key;
    const ks = (s.keys || []).find((x) => hotKey && x.key.join() === hotKey.join()) || k;
    let chartHtml = "";
    if (ks && ks.top?.length) {
      const c = chartDiv("chart short");
      const top = ks.top.slice(0, 8).reverse();
      const fair = ks.distinct ? 1 / ks.distinct : 0;
      after(() => plot(document.getElementById(c.id), [{ type: "bar", orientation: "h", y: top.map((t) => t.value), x: top.map((t) => t.share), marker: { color: C.s1 },
        hovertemplate: "%{y}: %{x:.1%} of rows<extra></extra>" }],
      { hovermode: "closest", margin: { l: 110, r: 16, t: 6, b: 36 }, xaxis: { title: `share of rows per ${ks.key.join(" + ")}`, tickformat: ".0%" },
        shapes: fair ? [{ type: "line", x0: fair, x1: fair, yref: "paper", y0: 0, y1: 1, line: { color: C.muted, width: 1.5, dash: "dot" } }] : [] }));
      chartHtml = `<div class="sub-h">Busiest ${esc(ks.key.join(" + "))} values</div>${c.html}<div class="vfoot">Dotted line: an even share (1 / ${fmt(ks.distinct)} keys). A bar far to its right is a hot key: one Spark task does its whole share.</div>`;
    }
    const sug = s.suggested_spec || {};
    return card(`Data layout · ${s.source?.object || s.source?.source || ""}`, `Measured on ${fmt(s.rows_measured)} rows${s.sampled ? ` (sample of ~${fmt(s.rows_estimated)})` : ""}. Each finding has its evidence and the fix.`,
      `<div class="row">${badge(s.status, s.status === "ok" ? "healthy" : s.status)}</div>
      <div class="kpis tight">${kpi("Data size", `${fmt(s.est_mb)} MB`, `${fmt(s.rows_estimated)} rows`)}${kpi("Shuffle partitions", fmt(sh.shuffle_partitions), "~128 MB each, AQE on")}${L.files ? kpi("Files", fmt(L.files), `${fmt(L.small_files)} under 32 MB · median ${fmt(L.median_file_mb)} MB`) : ""}${ks ? kpi(`Skew · ${ks.key.join(" + ")}`, `${fmt(ks.max_over_median)}× median`, `top key ${fmt(ks.top1_share, { pct: true })} of rows · Gini ${fmt(ks.gini)}`, "Rows of the busiest key value divided by the median key: the slowest task's extra work.") : ""}</div>
      ${chartHtml}
      <div class="sub-h">Findings</div>${table(s.findings || [], [{ k: "severity", badge: true }, { k: "issue", fmt: (v) => esc(String(v).replace(/_/g, " ")) }, { k: "evidence", fmt: (v) => `<span class="small">${esc(v)}</span>` },
        { k: "fix", fmt: (v, r) => `<span class="small">${esc(v)}</span>${r.code ? `<div class="mono small muted">${esc(r.code)}</div>` : ""}` }])}
      <div class="vfoot">Next: “write the Spark job with these fixes” uses salt ${fmt(sug.salt)}, ${sug.broadcast ? "broadcast join, " : ""}${fmt(sug.shuffle_partitions)} shuffle partitions${(sug.cluster_by || []).length ? `, ZORDER by ${esc(sug.cluster_by.join(", "))}` : ""}.</div>`);
  },
  job_code(s) {
    const chk = s.check || {};
    return card(`Spark job · ${s.name || ""}`, "Generated from the spec (and the diagnosis); checked before it can be scheduled.",
      `<div class="row">${badge(chk.ok ? "ok" : "error", chk.ok ? "checks passed" : `${chk.errors} blocking`)} ${chk.warnings ? badge("warning", `${chk.warnings} warnings`) : ""} ${(s.applied_from_diagnosis || []).map((a) => `<span class="chip-s">${esc(a)}</span>`).join(" ")}</div>
      <ul class="facts small">${(s.explain || []).map((e) => `<li>${esc(e)}</li>`).join("")}</ul>${codeBlock(s.code || "", `${s.handle || ""} · pyspark`)}
      <div class="vfoot">Say “schedule it on Databricks every night at 2:00” to deploy it (code jobs need no harness package on the cluster).</div>`);
  },
  code_check(s) {
    return card("Job code check", `${fmt(s.lines)} lines of ${esc(s.language)}. Errors block scheduling; warnings are Spark anti-patterns with a fix.`,
      `<div class="row">${badge(s.ok ? "ok" : "error", s.ok ? "can be scheduled" : `${s.errors} blocking`)} ${s.warnings ? badge("warning", `${s.warnings} warnings`) : ""} ${s.handle ? `<span class="mono small muted">${esc(s.handle)}</span>` : ""}</div>` +
      table(s.findings || [], [{ k: "severity", badge: true }, { k: "line", num: true }, { k: "message", fmt: (v) => `<span class="small">${esc(v)}</span>` }, { k: "fix", fmt: (v) => `<span class="small">${esc(v)}</span>` }], { emptyText: "no findings" }));
  },
};

function renderToolResult(tool, s) {
  if (!s || typeof s !== "object") return "";
  try {
    if (JOB_VIEWS[s.view]) return JOB_VIEWS[s.view](s);
    if (tool === "present") return renderPresent(s);
    if (tool === "visualize") return renderChart(s);
    if (tool === "draw_diagram") return renderDiagram(s);
    if (tool === "run_scenario") {
      const cmp = Object.entries(s.comparison || {}).filter(([, x]) => x && typeof x === "object" && "baseline" in x)
        .map(([k, x]) => ({ measure: k.replace(/_/g, " "), baseline: x.baseline, scenario: x.scenario, change: x.baseline ? (x.scenario - x.baseline) / Math.abs(x.baseline) : null }));
      const bp = Object.entries(s.by_period || {});
      const c = chartDiv("chart short");
      after(() => plot(document.getElementById(c.id), [{ x: bp.map((x) => x[0]), y: bp.map((x) => x[1].baseline), name: "baseline", mode: "lines", line: { color: C.s1, width: 2 } },
        { x: bp.map((x) => x[0]), y: bp.map((x) => x[1].scenario), name: "scenario", mode: "lines", line: { color: C.s2, width: 2 } }], { yaxis: { title: "demand units" } }));
      return card(`What-if: ${s.name}`, "Baseline plan (blue) vs the scenario (orange); the inventory policy is recomputed under the scenario.",
        `<div class="grid2"><div>${c.html}</div><div>${table(cmp, [{ k: "measure" }, { k: "baseline", num: true }, { k: "scenario", num: true }, { k: "change", num: true, f: { pct: true } }])}</div></div><div class="vfoot">assumptions: ${esc(JSON.stringify(s.assumptions || {}))}</div>`);
    }
    if (tool === "assess_disruption") {
      return card(`Disruption impact: ${(s.disruption?.type || "").replace(/_/g, " ")}${s.disruption?.partner ? " · " + s.disruption.partner : ""}`, s.meaning || "Projected on-hand vs forecast with the disruption applied; mitigations costed and chosen greedily, cheapest per unit recovered first.",
        `<div class="kpis tight">${kpi("Series impacted", fmt(s.series_impacted))}${kpi("Extra units short", fmt(s.extra_short_units))}${kpi("Revenue at risk", fmt(s.revenue_at_risk, { money: true }))}${kpi("Plan recovers", fmt(s.plan_recovers_units) + " units", `for ${fmt(s.plan_cost, { money: true })}${s.case_id ? " · case " + esc(s.case_id) : ""}`)}</div>` +
        `<div class="sub-h">Most impacted item-locations</div>` + table(s.top_impacted || [], [{ k: "unique_id", label: "item-location", fmt: (x) => `<span class="mono">${esc(x)}</span>` },
          { k: "extra_short", num: true, label: "extra units short" }, { k: "first_stockout_base", label: "stockout before" }, { k: "first_stockout", label: "stockout with disruption" },
          { k: "revenue_at_risk", num: true, label: "revenue at risk", f: { money: true, d: 2 } }]) +
        `<div class="sub-h">Mitigation plan (cheapest per unit recovered first)</div>` + table(s.plan || [], [{ k: "unique_id", label: "item-location", fmt: (x) => `<span class="mono">${esc(x)}</span>` },
          { k: "action", badge: true }, { k: "explain", label: "what", fmt: (x) => `<span class="small">${esc(x)}</span>` }, { k: "qty", num: true }, { k: "arrives" },
          { k: "cost", num: true, f: { money: true, d: 2 } }, { k: "recovers_units", num: true, label: "units recovered" }], { emptyText: "no feasible mitigation" }));
    }
    if (tool === "run_playbook" || tool === "run_demo") {
      const r = tool === "run_demo" ? s.plan : s.result;
      const steps = tool === "run_demo" ? s.steps : (s.steps || []).map((x) => ({ step: x.tool, status: x.status, detail: x.why }));
      if (!r) return "";
      return card(tool === "run_demo" ? `Demo ready (${s.dataset})` : `Plan run ${s.run_id || ""}`, "Every number below comes from the playbook's tools; artifacts keep full lineage.",
        planKpis(r) + `<details class="steps-d"><summary>${steps.length} steps</summary>${steps.map((x) => `<div class="small">${x.status === "ok" ? "✓" : "✕"} ${esc(x.step)} <span class="muted">${esc(x.detail || "")}</span></div>`).join("")}</details>`);
    }
    if (tool === "control_tower") {
      const e = s.execution || {}, cs = s.cases || {};
      return card(`Control tower · as of ${s.as_of || ""}`, "Execution health from the documents, cases and plan.",
        `<div class="kpis">${kpi("Open PO lines", fmt(e.open_po_lines), `${fmt(e.in_transit_lines)} in transit · ${fmt(e.past_due_po_lines)} past due`)}${kpi("Open PO value", fmt(e.open_po_value, { money: true }))}${kpi("Invoices on hold", fmt(e.invoices_on_hold), `${fmt(e.amount_at_risk_on_holds, { money: true })} at risk`)}${kpi("Active cases", fmt(cs.active), Object.entries(cs.by_priority || {}).filter(([, n]) => n).map(([p, n]) => badge(p, `${p} ${n}`)).join(" "))}</div>` +
        table((s.suppliers || []).filter((x) => x.score != null), [{ k: "partner" }, { k: "name" }, { k: "score", num: true }, { k: "tier", badge: true }, { k: "otif", num: true, f: { pct: true, d: 0 } }, { k: "lead_time_vs_contract", num: true, label: "lead time ×contract" }]));
    }
    if (tool === "match_invoices") return card("Three-way match", "Invoice ↔ PO/acknowledgement ↔ goods receipt, line by line within tolerance.",
      `<div class="row">${badge("pay", `${s.pay} pay`)} ${badge("hold", `${s.hold} hold`)} ${badge("awaiting_receipt", `${s.awaiting_receipt} awaiting receipt`)} <span class="muted small">${fmt(s.amount_at_risk, { money: true })} at risk</span></div>` +
      table(s.holds, [{ k: "invoice" }, { k: "supplier" }, { k: "po" }, { k: "amount", num: true, f: { money: true } }, { k: "amount_at_risk", num: true, label: "at risk", f: { money: true } }, { k: "why", fmt: (x) => esc((x || []).join(", ")) }]));
    if (tool === "draft_purchase_orders" || tool === "validate_purchase_orders") {
      const pos = s.pos || s.results || [];
      return card(tool === "draft_purchase_orders" ? "Draft purchase orders" : "PO checks", "Order-up-to − inventory position − open supply, by preferred contracted supplier; checked against contract, plan and budget.",
        `<div class="row">${s.drafts != null ? `<span class="small muted">${fmt(s.drafts)} drafts · ${fmt(s.value, { money: true })}</span>` : ""} ${Object.entries(s.decisions || {}).map(([k, n]) => badge(k, `${n} ${k.replace(/_/g, " ")}`)).join(" ")}</div>` +
        table(pos, [{ k: "po" }, { k: "supplier" }, { k: "lines", num: true }, { k: "value", num: true, f: { money: true } }, { k: "decision", badge: true }, { k: (p) => (p.findings || []).map((f) => f.code || f).join(", "), label: "findings" }]));
    }
    if (tool === "partner_scorecards") return renderScorecards((s.scorecards || []).filter((x) => x.pos), "");
    if (tool === "compare_reconciliation") {
      const res = (s.results || []).slice().sort((a, b) => b.mase_all_levels - a.mase_all_levels);
      const c = chartDiv("chart short");
      after(() => plot(document.getElementById(c.id), [{ type: "bar", orientation: "h", y: res.map((r) => r.method), x: res.map((r) => r.mase_all_levels),
        marker: { color: res.map((r) => (r.method === s.best_overall ? C.s2 : r.method.startsWith("base") ? C.muted : C.s1)) }, hovertemplate: "%{y}: MASE %{x:.3f}<extra></extra>" }],
      { hovermode: "closest", margin: { l: 140, r: 10, t: 6, b: 34 }, xaxis: { title: "MASE across all levels (lower is better)" } }));
      return card("Reconciliation methods compared", `Holdout accuracy per hierarchy level for each method; best overall in orange (${s.best_overall}), the unreconciled base forecast in gray.`, c.html + autoTable(s.results || []));
    }
    if (tool === "verify_serialization") return card("Serialization verification", "Chain of custody rebuilt from EPCIS events; suspect units open P1 cases.",
      `<div class="kpis tight">${kpi("Events", fmt(s.events))}${kpi("Units received", fmt(s.units_received))}${kpi("Issues", fmt(s.issues))}${kpi("Suspect units", fmt(s.suspect_units))}</div>` +
      table(Object.entries(s.by_kind || {}).map(([k, n]) => ({ check: k, findings: n, meaning: (s.checks || {})[k] })), [{ k: "check" }, { k: "findings", num: true }, { k: "meaning", fmt: (x) => `<span class="small">${esc(x || "")}</span>` }]));
    if (tool === "search_knowledge") return card("From policies and SOPs", "", (s.results || []).slice(0, 3).map((x) => `<div class="kb"><b>${esc(x.title)}</b> <span class="muted small">› ${esc(x.section || "")}</span><div class="small">${esc((x.text || "").slice(0, 300))}…</div></div>`).join(""));
    if (tool === "promise_orders") return card("Order promising", "Available-to-promise from on-hand + inbound supply, by priority.",
      `<div class="kpis tight">${kpi("Orders", fmt(s.orders))}${kpi("Fill on request date", fmt(s.fill_rate_on_request, { pct: true }))}${kpi("Backorder units", fmt(s.backorder_units))}</div><div class="row">${Object.entries(s.status_counts || {}).map(([k, n]) => badge(k, `${n} ${k.replace(/_/g, " ")}`)).join(" ")}</div>`);
    if (tool === "approve_purchase_orders") return card("POs approved", "", table(s.approved || [], autoCols(s.approved || [])) + (s.refused?.length ? `<div class="sub-h">Refused</div>${autoTable(s.refused)}` : ""));
    if (tool === "send_documents") return card("Documents sent", "Written to the partner outbox in each partner's format (X12 / EDIFACT / JSON).", autoTable(s.sent || []));
    if (tool === "release_invoices") return card("Invoices released", "", autoTable(s.released || []) + (s.refused?.length ? `<div class="sub-h">Refused</div>${autoTable(s.refused)}` : ""));
  } catch (err) {
    console.error(err);
    return card(tool, "could not draw this result", `<pre class="code">${esc(String(err))}</pre>`);
  }
  return "";
}

// ============================================================================================ conversation model
function newBlock(userText) {
  const b = { user: userText, parts: [], done: false, verification: null, steps: 0, toolCalls: 0, el: null };
  UI.blocks.push(b);
  return b;
}
const current = () => UI.blocks[UI.blocks.length - 1];

// Every part of a turn keeps its own DOM node: a streamed word re-renders only its text node, and charts drawn into
// a visual node are never wiped by later updates.
function renderThread() {
  const box = $("#thread");
  if (!UI.blocks.length) { box.innerHTML = welcome(); bindWelcome(); return; }
  box.replaceChildren(...UI.blocks.map(blockNode));
  box.scrollTop = box.scrollHeight;
}
function renderBlock(b) {
  if (!b.el || !b.el.isConnected) return renderThread();
  const box = $("#thread");
  const atBottom = box.scrollHeight - box.scrollTop - box.clientHeight < 120;
  blockNode(b);
  if (atBottom) box.scrollTop = box.scrollHeight;
}
function blockNode(b) {
  if (!b.el) {
    b.el = document.createElement("div");
    b.el.className = "turn";
    b.el.innerHTML = `<div class="umsg"><div class="ubub"></div></div><div class="amsg"><div class="avatar">${MARK}</div><div class="abody"></div></div>`;
    b.el.querySelector(".ubub").textContent = b.user;
    b.foot = document.createElement("div");
  }
  // text followed by more work is narration (shown quieter); the last text is the answer
  let later = false;
  for (let i = b.parts.length - 1; i >= 0; i--) {
    const p = b.parts[i];
    if (p.kind === "text") p.narr = later;
    else if (p.kind !== "note") later = true;
  }
  const nodes = b.parts.map(partNode);
  const fh = footHtml(b);
  if (b.foot._html !== fh) { b.foot.innerHTML = fh; b.foot._html = fh; }
  nodes.push(b.foot);
  const body = b.el.querySelector(".abody");
  const cur = Array.from(body.children);
  if (cur.length !== nodes.length || cur.some((n, i) => n !== nodes[i])) body.replaceChildren(...nodes);
  return b.el;
}
function partNode(p) {
  try {
    if (p.kind === "visual") {
      if (!p.el) { p.el = document.createElement("div"); p.el.className = "fx-card"; p.el.innerHTML = p.html || renderToolResult(p.tool, p.summary); bindThread(p.el); }
      return p.el;
    }
    if (!p.el) { p.el = document.createElement("div"); p.el.className = "fx-in"; }
    const html = partHtml(p);
    if (p.el._html !== html) { p.el.innerHTML = html; p.el._html = html; bindThread(p.el); }
  } catch (err) {
    console.error(err);
    if (!p.el) p.el = document.createElement("div");
    p.el.innerHTML = `<div class="note">${badge("warning", "could not show this part")} <span class="small muted">${esc(String(err && err.message || err))}</span></div>`;
  }
  return p.el;
}
function partHtml(p) {
  if (p.kind === "text") return p.text.trim() ? `<div class="answer${p.narr ? " narr" : ""}">${md(p.text)}</div>` : "";
  if (p.kind === "step") return `<div class="step ${p.status}" data-call="${esc(p.callId || "")}"><span class="sic">${p.status === "run" ? '<span class="spin"></span>' : p.status === "err" ? "✕" : "✓"}</span>
      <span class="stx">${esc(label(p.tool))}</span>${p.status !== "run" && p.seconds != null ? `<span class="sms">${p.seconds}s</span>` : ""}
      <details class="sdet"><summary>details</summary><div class="small muted">tool <span class="mono">${esc(p.tool)}</span></div>${p.args ? `<pre class="code">${esc(JSON.stringify(p.args, null, 2))}</pre>` : ""}${p.result ? `<pre class="code">${esc(JSON.stringify(p.result, null, 2).slice(0, 6000))}</pre>` : ""}</details></div>`;
  if (p.kind === "approval") return approvalHtml(p);
  if (p.kind === "note") return `<div class="note">${p.html}</div>`;
  return "";
}
function footHtml(b) {
  const v = b.verification;
  if (b.done) return `<div class="vbar">${v && v.total ? badge(v.unverified && v.unverified.length ? "warning" : "ok", `${v.verified}/${v.total} numbers traced to tool output`) : ""}
    <span class="muted small">${b.toolCalls ? `${b.toolCalls} tool calls` : ""}</span></div>`;
  return b.parts.some((p) => p.kind === "text" && p.text) ? "" : `<div class="thinking"><span class="dots"><span></span><span></span><span></span></span> working…</div>`;
}
function bindThread(root) {
  $$(".tview", root).forEach((a) => a.addEventListener("click", () => { const t = a.closest(".vcard").querySelector(".tview-body"); t.hidden = !t.hidden; }));
  $$("button[data-apr]", root).forEach((btn) => btn.addEventListener("click", async () => {
    $$(`button[data-apr="${btn.dataset.apr}"]`).forEach((x) => (x.disabled = true));
    try { await api(`/api/approvals/${btn.dataset.apr}`, { body: { approve: btn.dataset.ok === "1", by: "web" } }); } catch (e) { toast(e.message); }
  }));
  $$(".suggest-inline button", root).forEach((btn) => btn.addEventListener("click", () => send(btn.textContent)));
}

function approvalHtml(p) {
  const r = p.request;
  const st = r.status || "pending";
  return `<div class="appr ${st}"><div class="row"><b>Approval needed</b> ${badge(r.risk === "external" ? "high" : "medium", r.risk)} ${r.requires_human ? badge("critical", "guardrail: human required") : ""}</div>
    <div class="small" style="margin:4px 0">The agent wants to <b>${esc(label(r.tool).toLowerCase())}</b> (<span class="mono">${esc(r.tool)}</span>). ${esc(r.reason || "")}</div>
    <details><summary class="small">arguments</summary><pre class="code">${esc(JSON.stringify(r.arguments || {}, null, 2))}</pre></details>
    ${st === "pending" ? `<div class="row end"><button class="danger" data-apr="${r.id}" data-ok="0">Reject</button><button class="primary" data-apr="${r.id}" data-ok="1">Approve</button></div>`
      : `<div class="small">${badge(st)} by ${esc(r.decided_by || "")} · signed into the audit trail</div>`}</div>`;
}

// ============================================================================================ live events → conversation
function attachLive() {
  onEvent((e) => {
    const b = current();
    if (e.event === "live/reconnected") {
      refreshApprovalCount(); refreshStatus();
      if (UI.session) openSession(UI.session).then(() => toast("Reconnected: conversation brought up to date")).catch(() => {});
      return;
    }
    if (e.event === "approval/requested" || e.event === "approval/decided") refreshApprovalCount();
    if ((e.event === "playbook/step" || e.event === "demo/step") && UI.busy && e.tool) railMark(e.tool, e.status === "running" ? "run" : e.status === "error" ? "err" : "ok");
    if (!UI.session || !b) return;
    if (e.session_id && e.session_id !== UI.session && !(e.request && e.request.session_id === UI.session)) return;
    switch (e.event) {
      case "agent/delta": {
        if (b.done) return;
        let last = b.parts[b.parts.length - 1];
        if (!last || last.kind !== "text") { last = { kind: "text", text: "" }; b.parts.push(last); }
        last.text += e.text;
        renderBlock(b);
        break;
      }
      case "agent/revision":
        // the verifier sent the answer back for a rewrite: the rewrite streams next and replaces the answer shown so
        // far (appended, the whole answer would read twice, run together)
        if (b.done) return;
        while (b.parts.length && b.parts[b.parts.length - 1].kind === "text") b.parts.pop();
        renderBlock(b);
        break;
      case "tools/pre-execute":
        if (e.session_id !== UI.session) return;
        railMark(e.tool, "run");
        b.parts.push({ kind: "step", tool: e.tool, args: e.args, status: "run", callId: e.call_id });
        renderBlock(b);
        break;
      case "tool/result": {
        if (e.session_id !== UI.session) return;
        const st = [...b.parts].reverse().find((p) => p.kind === "step" && p.status === "run" && (p.callId === e.call_id || p.tool === e.tool));
        if (st) { st.status = e.is_error ? "err" : "ok"; st.seconds = e.seconds; st.result = e.summary; }
        railMark(e.tool, e.is_error ? "err" : "ok");
        b.toolCalls++;
        if (!e.is_error) {
          const html = renderToolResult(e.tool, e.summary);
          if (html) b.parts.push({ kind: "visual", tool: e.tool, summary: e.summary, html });
        }
        renderBlock(b);
        break;
      }
      case "approval/requested":
        if (e.request.session_id !== UI.session) return;
        b.parts.push({ kind: "approval", request: e.request });
        UI.approvals[e.request.id] = b.parts[b.parts.length - 1];
        renderBlock(b);
        break;
      case "approval/decided": {
        const p = UI.approvals[e.request.id];
        if (p) { p.request = e.request; renderBlock(b); }
        break;
      }
      case "turn/end":
        if (e.session_id !== UI.session) return;
        // the final (possibly verifier-revised) answer replaces the text streamed after the last tool step
        while (b.parts.length && b.parts[b.parts.length - 1].kind === "text") b.parts.pop();
        if (e.text) b.parts.push({ kind: "text", text: e.text });
        if (e.error) b.parts.push({ kind: "note", html: badge("error", "error") + " " + esc(e.error) });
        b.done = true; b.verification = e.verification; b.steps = e.steps;
        UI.busy = false; setBusy(false); railSettle();
        renderBlock(b);
        loadSessions();
        refreshStatus();
        break;
      case "turn/error":
        b.parts.push({ kind: "note", html: badge("error", "error") + " " + esc(e.error) });
        b.done = true; UI.busy = false; setBusy(false);
        renderBlock(b);
        break;
    }
  });
}

// ============================================================================================ sending
async function ensureSession() {
  if (UI.session) return;
  const s = await api("/api/sessions", { body: { agent: "copilot" } });
  UI.session = s.id;
  history.replaceState(null, "", `#/c/${s.id}`);
}
async function send(text) {
  text = (text || "").trim();
  if (!text || UI.busy) return;
  let full = text;
  if (UI.attachments.length) {
    full = UI.attachments.map((a) => a.type === "connection"
      ? `[Data source: connection '${a.connection}', object '${a.object}'${a.mappingText ? ` — ${a.mappingText}` : ""}. Load it with load_dataset(source='connector:${a.connection}', object='${a.object}'${a.mappingArgs ? ", " + a.mappingArgs : ""}).]`
      : `[Attached file: ${a.path}${a.columns.length ? ` — columns: ${a.columns.join(", ")}` : ""}]`).join("\n") + "\n" + text;
    UI.attachments = [];
    renderAttachments();
  }
  await ensureSession();
  railReset();
  newBlock(text);
  UI.busy = true; setBusy(true);
  renderThread();
  $("#input").value = "";
  autosize();
  try { await api(`/api/sessions/${UI.session}/messages`, { body: { text: full } }); }
  catch (e) { const b = current(); b.parts.push({ kind: "note", html: badge("error", "error") + " " + esc(e.message) }); b.done = true; UI.busy = false; setBusy(false); renderBlock(b); }
}
function setBusy(on) { $("#send").disabled = on; $("#send").textContent = on ? "Working…" : "Send"; document.body.classList.toggle("is-busy", !!on); renderRail(); }

// ============================================================================================ welcome + suggestions
const SUGGEST = [
  ["Get started", ["Set up the demo on the real Walmart M5 data", "What data do you have, and what can you do with it?"]],
  ["Plan", ["Give me a summary of the current plan", "How accurate is the forecast compared with a naive baseline? Show the leaderboard.", "Show the forecast for the item-store most at risk of stocking out", "Do the store forecasts add up to the total? Show what reconciliation changed."]],
  ["What-if", ["What if demand in California rises 15%? Compare orders, safety stock and stockout risk.", "What happens to safety stock if we raise the service level to 98%?", "Supplier SUP2 is 4 weeks late: what is the impact and what do you recommend?"]],
  ["Buy & pay", ["Why are invoices on hold, and how much money is at risk?", "Draft purchase orders from the plan and approve the clean ones", "Which supplier performs worst? Show the scorecards."]],
  ["Schedule & engineer", ["Schedule the weekly forecast every Monday at 6:00 (India time) and show me the plan first", "What jobs are scheduled, and how did their last runs go?",
    "Check the sales table in my lake for data skew, partition and small-file problems", "Write a Spark job that aggregates daily sales to weekly per store and item, with the skew fixes, and schedule it on Databricks"]],
  ["Visualize & explain", ["Chart weekly demand by state for the last year", "Show weekly demand by store for the last year as a 3D surface",
    "Plot every item's safety stock against its mean demand and demand variability in 3D", "Draw our supply network: suppliers, us and customers, with the documents they exchange", "Draw a diagram of how the weekly planning run works, step by step"]],
];
const GROUP_ICON = {
  "Get started": '<path d="M6 4.5v11l9-5.5z"/>',
  "Plan": '<path d="M3 15.5 7.5 10l3 3L17 5.5"/><path d="M13 5.5h4v4"/>',
  "What-if": '<path d="M5 3.5v13M5 10h4.5a4 4 0 0 0 4-4V3.5M13.5 16.5v-3.5"/><circle cx="13.5" cy="12" r="1.6"/>',
  "Buy & pay": '<path d="M5 3h10v14l-2.5-1.6L10 17l-2.5-1.6L5 17z"/><path d="M7.5 7h5M7.5 10h5"/>',
  "Schedule & engineer": '<circle cx="10" cy="10" r="6.5"/><path d="M10 6.5V10l2.5 1.6"/>',
  "Visualize & explain": '<rect x="3" y="3" width="5.5" height="5.5" rx="1"/><rect x="11.5" y="11.5" width="5.5" height="5.5" rx="1"/><path d="M8.5 5.75h3a2.5 2.5 0 0 1 2.5 2.5v3.25"/>',
};
const icon = (inner) => `<svg viewBox="0 0 20 20" aria-hidden="true">${inner}</svg>`;

// the plan's headline numbers, as cells of one strip (LiveKit-style bordered cells)
function planCells(lr) {
  if (!lr) return `<div class="ps-cell ps-empty"><span class="ps-l">No plan yet</span><span class="ps-s">Run the demo on real Walmart M5 data, or connect your own data from Data &amp; plugins.</span></div>`;
  const k = lr.kpis || {}, e = k.ensemble_vs_baseline || {}, inv = (k.inventory || {}).status_counts || {}, hz = k.horizon || {};
  const cell = (l, v, sub, i) => `<div class="ps-cell" style="animation-delay:${(0.5 + i * 0.08).toFixed(2)}s"><span class="ps-l">${l}</span><b class="ps-v">${v}</b><span class="ps-s">${sub}</span></div>`;
  return [
    e.ensemble_mase != null ? cell("Accuracy", `MASE ${fmt(e.ensemble_mase, { d: 2 })}`, `naive ${fmt(e.baseline_mase, { d: 2 })} · <span class="good">${fmt(e.improvement_pct, { d: 0 })}% better</span>`, 0) : "",
    k.dq_score_before != null ? cell("Data quality", `${k.dq_score_before}<span class="arrow">→</span>${k.dq_score_after}`, "score out of 100, after auto-fixes", 1) : "",
    k.forecast_total != null ? cell(`Next ${hz.h || ""} weeks`, fmt(k.forecast_total, { d: 0 }), "units forecast, reconciled", 2) : "",
    inv.stockout_risk != null ? cell("Stockout risk", `${inv.stockout_risk} items`, `${inv.reorder_now || 0} to reorder now`, 3) : "",
  ].join("");
}

function welcome() {
  const lr = UI.overview?.last_run;
  const words = ["Harness", "your"].map((w, i) => `<span class="word" style="animation-delay:${0.08 + i * 0.08}s">${w}</span>`).join(" ");
  return `<div class="welcome">
    <section class="hero">
      <div class="iso-host" id="iso" role="img" aria-label="The harness as a circuit board: your data, quality checks, planning engines, the agent, the ways you reach it, and scheduled jobs writing back to your lake"></div>
      <div class="hero-copy">
        <h1>${words} <span class="word accent" style="animation-delay:.26s">supply chain.</span></h1>
        <p class="hero-sub">The open agent harness for forecasting and planning: your data, your models, every number traced.</p>
        <ul class="hero-list" id="hero-list" aria-label="What it does, stage by stage"></ul>
        <div class="cta"><button class="primary lg" id="w-data">Connect your data</button><button class="lg" id="w-try">Try a what-if</button></div>
      </div>
    </section>

    <section class="lk-sec">
      <div class="sec-head"><div><div class="eyebrow">Your plan right now</div><h2>${lr ? `Demand, <span class="accent">forecast</span> and risk` : `No plan <span class="accent">yet</span>`}</h2></div>
        <div class="sec-actions">${lr ? `${badge("ok", "plan ready")}` : badge("info", "no plan yet")}<button class="sm" id="w-plugins">${icon('<path d="M8 3.5h-4.5v13h13V12M11.5 3.5h5v5M16.5 3.5 9 11"/>')}Plugins</button>
          <button class="sm" id="w-jobs">${icon('<circle cx="10" cy="10" r="6.5"/><path d="M10 6.5V10l2.5 1.6"/>')}Schedules</button></div></div>
      <div class="lk-panel plan-panel">
        <div class="pp-chart" id="hcard">
          <div class="hhead"><div class="htitle">Total demand, history and forecast</div>${lr ? `<div class="hsub mono" id="hsub" title="${esc(lr.label || lr.dataset || "")}">${esc(lr.label || lr.dataset || "")}</div>` : ""}</div>
          <svg class="pulse" id="pulse" role="img" aria-label="Total demand history and forecast"></svg>
          <div class="hlegend" id="hlegend"></div>
        </div>
        <div class="pp-stats">${planCells(lr)}</div>
      </div>
    </section>

    <section class="lk-sec">
      <div class="sec-head"><div><div class="eyebrow">Start with a question</div><h2>Ask in <span class="accent">plain words</span></h2></div></div>
      <div class="ask-grid">${SUGGEST.map(([g, qs], i) => `<div class="ask-card" style="animation-delay:${(0.1 + i * 0.06).toFixed(2)}s">
          <div class="ac-h">${icon(GROUP_ICON[g] || "")}<b>${esc(g)}</b></div>
          ${qs.map((q) => `<button class="sq"><span>${esc(q)}</span><i aria-hidden="true">→</i></button>`).join("")}</div>`).join("")}</div>
    </section></div>`;
}

// the welcome chart: real total demand + reconciled forecast with its 10–90% band, drawn in, then scanned
async function drawPulse() {
  const svg = $("#pulse");
  if (!svg) return;
  let d;
  try { d = await api("/api/view/pulse?weeks=52"); } catch { d = { available: false }; }
  if (!svg.isConnected) return;
  if (!d.available || !d.history.length) {
    svg.outerHTML = `<div class="empty" style="margin-top:8px">The chart appears once a plan exists: ask “Set up the demo on the real Walmart M5 data”.</div>`;
    return;
  }
  const W = Math.max(320, svg.clientWidth || 520), H = 210, m = { l: 46, r: 12, t: 10, b: 22 };
  const pts = [...d.history.map((p) => ({ t: +new Date(p.ds), y: p.y })), ...d.forecast.map((p) => ({ t: +new Date(p.ds), y: p.hi ?? p.y }))];
  const t0 = pts[0].t, t1 = pts[pts.length - 1].t, ymax = Math.max(...pts.map((p) => p.y)) * 1.08;
  const X = (t) => m.l + ((t - t0) / (t1 - t0 || 1)) * (W - m.l - m.r), Y = (v) => H - m.b - (v / (ymax || 1)) * (H - m.t - m.b);
  const line = (arr, k = "y") => arr.map((p, i) => `${i ? "L" : "M"}${X(+new Date(p.ds)).toFixed(1)},${Y(p[k]).toFixed(1)}`).join(" ");
  const hist = d.history, fc = d.forecast, lastH = hist[hist.length - 1];
  const area = `${line(hist)} L${X(+new Date(lastH.ds)).toFixed(1)},${Y(0)} L${X(+new Date(hist[0].ds)).toFixed(1)},${Y(0)} Z`;
  const band = fc.length && fc[0].lo != null ? `${line(fc, "hi")} ${fc.slice().reverse().map((p) => `L${X(+new Date(p.ds)).toFixed(1)},${Y(p.lo).toFixed(1)}`).join(" ")} Z` : "";
  const fline = fc.length ? `M${X(+new Date(lastH.ds)).toFixed(1)},${Y(lastH.y).toFixed(1)} ` + line(fc).replace(/^M/, "L") : "";
  const xn = X(+new Date(lastH.ds));
  const ticks = [0, 0.5, 1].map((f) => ymax / 1.08 * f);
  const short = (v) => (v >= 1000 ? (v / 1000).toFixed(v >= 10000 ? 0 : 1) + "k" : Math.round(v));
  svg.setAttribute("viewBox", `0 0 ${W} ${H}`);
  svg.style.setProperty("--sweep-w", `${W - m.r}px`);
  svg.innerHTML = `<defs><linearGradient id="hgrad" x1="0" x2="0" y1="0" y2="1"><stop offset="0" stop-color="${C.s1}" stop-opacity=".28"/><stop offset="1" stop-color="${C.s1}" stop-opacity="0"/></linearGradient>
      <linearGradient id="sgrad" x1="0" x2="1"><stop offset="0" stop-color="${C.accent}" stop-opacity="0"/><stop offset=".5" stop-color="${C.accent}" stop-opacity=".12"/><stop offset="1" stop-color="${C.accent}" stop-opacity="0"/></linearGradient></defs>
    ${ticks.map((v) => `<line class="grid" x1="${m.l}" x2="${W - m.r}" y1="${Y(v)}" y2="${Y(v)}"/><text class="ax" x="${m.l - 6}" y="${Y(v) + 3}" text-anchor="end">${short(v)}</text>`).join("")}
    <text class="ax" x="${m.l}" y="${H - 6}">${esc(hist[0].ds.slice(0, 7))}</text>
    <text class="ax" x="${W - m.r}" y="${H - 6}" text-anchor="end">${esc(fc.length ? fc[fc.length - 1].ds.slice(0, 7) : lastH.ds.slice(0, 7))}</text>
    <path class="area" d="${area}"/>
    ${band ? `<path class="band" d="${band}"/>` : ""}
    <line class="now" x1="${xn}" x2="${xn}" y1="${m.t}" y2="${H - m.b}"/><text class="nowlab" x="${xn + 4}" y="${m.t + 9}">forecast →</text>
    <path id="phist" d="${line(hist)}" fill="none"/>
    ${fline ? `<path class="fc" d="${fline}"/>` : ""}
    ${d.anomalies.map((a, i) => `<g style="animation-delay:${2.1 + i * 0.15}s"><circle class="anom-ring" cx="${X(+new Date(a.ds))}" cy="${Y(a.y)}" r="4" style="animation-delay:${2.3 + i * 0.4}s"/><circle class="anom" cx="${X(+new Date(a.ds))}" cy="${Y(a.y)}" r="4" style="animation-delay:${2.1 + i * 0.15}s"><title>${esc(a.ds.slice(0, 10))}: ${a.count} series flagged as anomalous</title></circle></g>`).join("")}
    <rect class="sweep" x="0" y="${m.t}" width="60" height="${H - m.t - m.b}"/>
    <line id="pcross" x1="0" x2="0" y1="${m.t}" y2="${H - m.b}" stroke="${C.ink}" stroke-opacity=".3" visibility="hidden"/>
    <g id="ptip" visibility="hidden"><rect rx="6" height="34" fill="${C.tipBg}" stroke="${C.axis}"/><text fill="${C.ink}" font-size="11" x="8" y="14"></text><text fill="${C.text}" font-size="10.5" x="8" y="27"></text></g>`;
  const ph = $("#phist", svg), L = ph.getTotalLength();
  ph.style.strokeDasharray = L; ph.style.strokeDashoffset = L;
  requestAnimationFrame(() => ph.classList.add("hist"));
  $("#hlegend").innerHTML = `<span><i style="border-color:${C.s1}"></i>Total demand (${esc(d.unit)})</span><span><i class="dash" style="border-color:${C.s2}"></i>Forecast, reconciled</span>
    ${band ? `<span><i style="border-color:${C.band};border-top-width:8px;vertical-align:0"></i>10–90% range</span>` : ""}
    ${d.anomalies.length ? `<span><i class="dotm" style="background:${C.critical}"></i>Weeks with most anomalies</span>` : ""}`;
  // hover: nearest week, value and whether it is history or forecast
  const all = [...hist.map((p) => ({ ...p, k: "history" })), ...fc.map((p) => ({ ...p, k: "forecast" }))];
  const cross = $("#pcross", svg), tip = $("#ptip", svg);
  svg.addEventListener("mousemove", (ev) => {
    const r = svg.getBoundingClientRect(), x = ((ev.clientX - r.left) / r.width) * W;
    let best = all[0], bd = Infinity;
    all.forEach((p) => { const dx = Math.abs(X(+new Date(p.ds)) - x); if (dx < bd) { bd = dx; best = p; } });
    const px = X(+new Date(best.ds));
    cross.setAttribute("x1", px); cross.setAttribute("x2", px); cross.setAttribute("visibility", "visible");
    const [t1el, t2el] = tip.querySelectorAll("text");
    t1el.textContent = `${best.ds.slice(0, 10)} · ${best.k}`;
    t2el.textContent = `${fmt(best.y, { d: 0 })} units${best.k === "forecast" && best.lo != null ? ` (${fmt(best.lo, { d: 0 })}–${fmt(best.hi, { d: 0 })})` : ""}`;
    const tw = Math.max(t1el.getComputedTextLength(), t2el.getComputedTextLength()) + 16;
    tip.querySelector("rect").setAttribute("width", tw);
    tip.setAttribute("transform", `translate(${Math.min(px + 8, W - tw - 2)},${m.t + 4})`);
    tip.setAttribute("visibility", "visible");
  });
  svg.addEventListener("mouseleave", () => { cross.setAttribute("visibility", "hidden"); tip.setAttribute("visibility", "hidden"); });
}
function bindWelcome() {
  $$(".sq").forEach((b) => b.addEventListener("click", () => send(b.querySelector("span").textContent)));
  const settings = (tab) => window.openSettings && openSettings(tab);
  $("#w-data")?.addEventListener("click", () => settings("connections"));
  $("#w-try")?.addEventListener("click", () => send(SUGGEST.find(([g]) => g === "What-if")[1][0]));
  $("#w-plugins")?.addEventListener("click", () => settings("plugins"));
  $("#w-jobs")?.addEventListener("click", () => settings("schedules"));
  // the architecture board walks its stages by itself; the list beside it holds a stage, clicking opens where it is configured
  const host = $("#iso");
  if (host && window.Flow) {
    try { Flow.mount(host, { list: $("#hero-list"), copy: $(".hero-copy"), onPick: (key) => settings(key === "data" ? "connections" : key === "execute" ? "schedules" : key === "agent" ? "models" : "plugins") }); }
    catch (err) { console.error(err); host.innerHTML = ""; }
  }
  drawPulse();
}

// ============================================================================================ sessions (history)
async function loadSessions() {
  let list = [];
  try { list = await api("/api/sessions"); } catch {}
  const mine = list.filter((s) => s.agent === "copilot").slice(0, 40);
  $("#sessions").innerHTML = mine.map((s) => `<a class="sess ${s.id === UI.session ? "on" : ""}" href="#/c/${s.id}" title="${esc(s.title)}">${esc(s.title || "Conversation")}</a>`).join("") || `<div class="muted small" style="padding:6px 10px">No conversations yet</div>`;
}
async function openSession(sid) {
  const d = await api(`/api/sessions/${sid}`);
  UI.session = sid; UI.blocks = []; UI.approvals = {};
  let b = null;
  const pendingCalls = {};
  for (const ev of d.events) {
    const t = ev.type, x = ev.data || {};
    if (t === "user_message") { b = newBlock(x.text.replace(/^\[(Attached file|Data source):[^\n]*\n/gm, "")); continue; }
    if (!b) continue;
    if (t === "assistant_message") {
      if (x.revision) while (b.parts.length && b.parts[b.parts.length - 1].kind === "text") b.parts.pop();
      if (x.text) b.parts.push({ kind: "text", text: x.text });
      (x.tool_calls || []).forEach((c) => {
        const p = { kind: "step", tool: c.name, status: "run", callId: c.id };
        try { p.args = typeof c.arguments === "string" ? JSON.parse(c.arguments) : c.arguments; } catch {}
        b.parts.push(p); pendingCalls[c.id] = p;
      });
    } else if (t === "tool_result") {
      const p = pendingCalls[x.tool_call_id];
      let summary = x.view || null; // full summary, kept when the model's copy was truncated
      if (!summary) try { summary = JSON.parse(x.content); } catch {}
      if (p) { p.status = x.is_error ? "err" : "ok"; p.result = summary || x.content; }
      b.toolCalls++;
      if (!x.is_error && summary) { const html = renderToolResult(x.name, summary); if (html) b.parts.push({ kind: "visual", tool: x.name, summary, html }); }
    } else if (t === "verification") { b.verification = x; }
    else if (t === "turn_end") { b.done = true; }
  }
  const last = current();
  RAIL.run = {}; RAIL.done = {}; RAIL.failed = {};
  (last ? last.parts : []).filter((p) => p.kind === "step").forEach((p) => railMark(p.tool, p.status === "run" && last.done ? "ok" : p.status === "run" ? "run" : p.status));
  renderRail();
  UI.busy = !!(last && !last.done);
  setBusy(UI.busy);
  renderThread();
  loadSessions();
}

// ============================================================================================ attachments, approvals, status
function renderAttachments() {
  $("#attachments").innerHTML = UI.attachments.map((a, i) => a.type === "connection"
    ? `<span class="chip conn">⛁ ${esc(a.connection)} · ${esc(a.object)} <a href="javascript:void(0)" data-rm="${i}">✕</a></span>`
    : `<span class="chip">📎 ${esc(a.name)} <span class="muted">${a.columns.length ? a.columns.length + " columns" : fmt(a.bytes) + " bytes"}</span> <a href="javascript:void(0)" data-rm="${i}">✕</a></span>`).join("");
  $$("[data-rm]").forEach((x) => x.addEventListener("click", () => { UI.attachments.splice(+x.dataset.rm, 1); renderAttachments(); }));
}
async function uploadFiles(files) {
  for (const f of files) {
    try {
      const r = await api(`/api/upload?name=${encodeURIComponent(f.name)}`, { body: f, raw: true, headers: { "content-type": "application/octet-stream" } });
      UI.attachments.push(r);
      toast(`Attached ${r.name}`);
    } catch (e) { toast(e.message, 5000); }
  }
  renderAttachments();
}
async function refreshApprovalCount() {
  try {
    const a = await api("/api/approvals");
    const n = a.pending.length;
    const el = $("#appr-pill");
    el.hidden = n === 0;
    el.textContent = `${n} approval${n === 1 ? "" : "s"} waiting`;
    el.onclick = () => openApprovals(a.pending);
  } catch {}
}
function openApprovals(pending) {
  const b = current();
  if (!b) return;
  pending.filter((r) => !UI.approvals[r.id]).forEach((r) => { const p = { kind: "approval", request: r }; b.parts.push(p); UI.approvals[r.id] = p; });
  renderBlock(b);
}
async function refreshStatus() {
  try { UI.overview = await api("/api/overview"); } catch { return; }
  const lr = UI.overview.last_run;
  $("#plan-status").innerHTML = lr ? `<div class="pl">${badge("ok", "plan ready")}</div><div class="pd" title="${esc(lr.label || "")}">${esc(lr.label || lr.dataset || "")}</div>`
    : `<div class="pl">${badge("info", "no plan yet")}</div>`;
}

// ============================================================================================ boot
function autosize() { const t = $("#input"); t.style.height = "auto"; t.style.height = Math.min(t.scrollHeight, 220) + "px"; }
async function route() {
  const m = location.hash.match(/^#\/c\/(ses_[a-z0-9]+)/);
  if (m && m[1] !== UI.session) { try { await openSession(m[1]); } catch { UI.session = null; UI.blocks = []; renderThread(); } }
  else if (!m) { UI.session = null; UI.blocks = []; railReset(); renderThread(); loadSessions(); }
}
document.addEventListener("DOMContentLoaded", async () => {
  connectEvents();
  attachLive();
  renderRail();
  await refreshStatus();
  $("#send").addEventListener("click", () => send($("#input").value));
  $("#input").addEventListener("keydown", (e) => { if (e.key === "Enter" && !e.shiftKey) { e.preventDefault(); send($("#input").value); } });
  $("#input").addEventListener("input", autosize);
  $("#new").addEventListener("click", () => { location.hash = "#/"; });
  $("#attach").addEventListener("click", () => $("#file").click());
  $("#attach-conn").addEventListener("click", () => window.openSettings && openSettings("connections"));
  $("#file").addEventListener("change", (e) => { uploadFiles([...e.target.files]); e.target.value = ""; });
  const main = $(".main");
  main.addEventListener("dragover", (e) => { e.preventDefault(); main.classList.add("drop"); });
  main.addEventListener("dragleave", () => main.classList.remove("drop"));
  main.addEventListener("drop", (e) => { e.preventDefault(); main.classList.remove("drop"); uploadFiles([...e.dataTransfer.files]); });
  window.addEventListener("hashchange", route);
  await route();
  loadSessions();
  refreshApprovalCount();
});
