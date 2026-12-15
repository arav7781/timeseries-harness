/* Core helpers shared by the agent UI: API calls, formatting, badges, tables, charts, live events. */
"use strict";

const $ = (sel, root = document) => root.querySelector(sel);
const $$ = (sel, root = document) => Array.from(root.querySelectorAll(sel));
const esc = (v) => String(v ?? "").replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
// a provider's logo (logos.js) in its brand colour; a folder for local files and a delta for Delta Lake, which have no mark
const MARK_FALLBACK = { local: ["#a3acb9", '<path d="M2.5 6.5a2 2 0 0 1 2-2h4.2l2.1 2.4h8.7a2 2 0 0 1 2 2v9.6a2 2 0 0 1-2 2h-15a2 2 0 0 1-2-2z" fill="none" stroke="currentColor" stroke-width="1.9" stroke-linejoin="round"/>'],
  delta: ["#2ec7ea", '<path d="M12 3.2 21.4 19.6H2.6z" fill="none" stroke="currentColor" stroke-width="2.4" stroke-linejoin="round"/><path d="M7.4 15.6c1.6-1.6 3.1-1.6 4.6 0s3 1.6 4.6 0" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round"/>'] };
let bmSeq = 0;
// one path in the mark's colour, or several paths with their own fills, opacities and gradients (multi-colour logos)
function bmPaths(m) {
  const ev = (p) => (p.ev ? ' fill-rule="evenodd" clip-rule="evenodd"' : "");
  if (!m.paths) return `<path fill="currentColor"${ev(m)} d="${m.d}"/>`;
  const uid = `bmg${++bmSeq}_`;
  let defs = "";
  const body = m.paths.map((p, i) => {
    let fill = p.c || "currentColor";
    if (p.g) {
      const [x1, y1, x2, y2, stops] = p.g;
      defs += `<linearGradient id="${uid}${i}" gradientUnits="userSpaceOnUse" x1="${x1}" y1="${y1}" x2="${x2}" y2="${y2}">`
        + stops.map(([o, c, a]) => `<stop offset="${o}" stop-color="${c}" stop-opacity="${a}"/>`).join("") + "</linearGradient>";
      fill = `url(#${uid}${i})`;
    }
    return `<path fill="${fill}"${p.o != null ? ` fill-opacity="${p.o}"` : ""}${ev(p)} d="${p.d}"/>`;
  }).join("");
  return (defs ? `<defs>${defs}</defs>` : "") + body;
}
function brandMark(id) {
  const m = (window.BRAND_MARKS || {})[id];
  if (m) return `<svg class="bm" viewBox="0 0 24 24" style="color:${m.color}" role="img" aria-label="${esc(m.title)}">${bmPaths(m)}</svg>`;
  const f = MARK_FALLBACK[id] || ["#8a8a8a", '<rect x="3.5" y="3.5" width="17" height="17" rx="4" fill="none" stroke="currentColor" stroke-width="1.9"/>'];
  return `<svg class="bm" viewBox="0 0 24 24" style="color:${f[0]}" aria-hidden="true">${f[1]}</svg>`;
}

function fmt(v, opts = {}) {
  if (v === null || v === undefined || v === "") return "—";
  if (typeof v === "number") {
    if (!isFinite(v)) return "—";
    if (opts.pct) return (v * 100).toFixed(opts.d ?? 1) + "%";
    if (opts.money) return "$" + v.toLocaleString(undefined, { maximumFractionDigits: opts.d ?? (Math.abs(v) < 1000 ? 2 : 0) });
    const a = Math.abs(v);
    const d = opts.d ?? (a >= 1000 ? 0 : a >= 10 ? 1 : a >= 1 ? 2 : 3);
    return v.toLocaleString(undefined, { maximumFractionDigits: d });
  }
  if (typeof v === "boolean") return v ? "yes" : "no";
  if (Array.isArray(v)) return v.map((x) => (typeof x === "object" ? JSON.stringify(x) : x)).join(", ");
  if (typeof v === "object") return JSON.stringify(v);
  const s = String(v);
  return /^\d{4}-\d{2}-\d{2}T00:00:00/.test(s) ? s.slice(0, 10) : s;
}

async function api(path, opts = {}) {
  const ctl = new AbortController();
  const ms = opts.timeout ?? (opts.raw ? 300000 : 60000);
  const timer = setTimeout(() => ctl.abort(), ms);
  const init = { method: opts.method || (opts.body !== undefined ? "POST" : "GET"), headers: { ...(opts.raw ? {} : { "content-type": "application/json" }), ...(opts.headers || {}) }, signal: ctl.signal };
  if (opts.body !== undefined) init.body = opts.raw ? opts.body : JSON.stringify(opts.body);
  let r, txt;
  try {
    r = await fetch(path, init);
    txt = await r.text();
  } catch (err) {
    const e = new Error(err.name === "AbortError" ? `The server took longer than ${Math.round(ms / 1000)}s to answer (${path.split("?")[0]})` : "Cannot reach the harness server. Is `tsh serve` still running?");
    e.status = 0;
    throw e;
  } finally { clearTimeout(timer); }
  let data;
  try { data = txt ? JSON.parse(txt) : null; } catch { data = { detail: txt }; }
  if (!r.ok) { const e = new Error((data && (data.detail || data.error)) || r.statusText); e.status = r.status; throw e; }
  return data;
}

function toast(msg, ms = 2600) {
  const t = $("#toast");
  t.textContent = msg;
  t.classList.add("show");
  clearTimeout(t._h);
  t._h = setTimeout(() => t.classList.remove("show"), ms);
}

// status: colour + icon + label, never colour alone
const STATUS_CLASS = {
  running: "info", queued: "info", submitted: "info", tip: "info", paused: "neutral",
  failed: "critical",
  ok: "good", pay: "good", approve: "good", approved: "good", confirmed: "good", resolved: "good", closed: "good", on_track: "good", A: "good", validated: "good", matched: "good", sent: "good",
  info: "info", low: "info", draft: "info", in_progress: "info", awaiting_receipt: "info", acknowledged: "info", open: "info", B: "info", P4: "info", promised: "info",
  warning: "warning", medium: "warning", needs_review: "warning", reorder_now: "warning", confirmed_late: "warning", partial: "warning", waiting_partner: "warning", overstock: "warning", at_risk: "warning", C: "warning", P3: "warning",
  serious: "serious", high: "serious", hold: "serious", on_hold: "serious", P2: "serious", backorder: "serious",
  error: "critical", critical: "critical", reject: "critical", rejected: "critical", rejected_by_checks: "critical", stockout_risk: "critical", breached: "critical", P1: "critical", D: "critical",
};
const STATUS_ICON = { good: "✓", info: "•", warning: "!", serious: "▲", critical: "✕", neutral: "·" };
function badge(v, label) {
  const cls = STATUS_CLASS[v] || "neutral";
  return `<span class="badge b-${cls}">${STATUS_ICON[cls]} ${esc(label ?? String(v ?? "—").replace(/_/g, " "))}</span>`;
}
const info = (text) => (text ? `<span class="info" title="${esc(text)}">i</span>` : "");
function kpi(label, value, sub = "", tipText = "") {
  return `<div class="kpi"><div class="label">${esc(label)} ${info(tipText)}</div><div class="value">${value}</div>${sub ? `<div class="sub">${sub}</div>` : ""}</div>`;
}
const arrow = (a, b, o = {}) => `${fmt(a, o)}<span class="arrow">→</span>${fmt(b, o)}`;

/** Sortable table. cols: [{k, label, num, f, fmt(v,row), tip, badge}] */
function table(rows, cols, opts = {}) {
  if (!rows || !rows.length) return `<div class="muted small" style="padding:6px 0">${opts.emptyText || "nothing to show"}</div>`;
  const id = "t" + Math.random().toString(36).slice(2, 8);
  const max = opts.max ?? 300;
  const state = { rows: rows.slice(), sortK: null, dir: 1 };
  const cell = (c, r) => {
    const v = typeof c.k === "function" ? c.k(r) : r[c.k];
    if (c.badge) return badge(v);
    if (c.fmt) return c.fmt(v, r);
    return esc(fmt(v, c.f || {}));
  };
  const body = () => state.rows.slice(0, max).map((r) => `<tr>${cols.map((c) => `<td class="${c.num ? "num" : ""}">${cell(c, r)}</td>`).join("")}</tr>`).join("");
  setTimeout(() => {
    const root = document.getElementById(id);
    if (!root) return;
    $$("th", root).forEach((th) => th.addEventListener("click", () => {
      const c = cols[+th.dataset.i];
      const key = (r) => (typeof c.k === "function" ? c.k(r) : r[c.k]);
      state.dir = state.sortK === th.dataset.i ? -state.dir : (c.num ? -1 : 1);
      state.sortK = th.dataset.i;
      state.rows.sort((a, b) => { const x = key(a), y = key(b); if (x === y) return 0; if (x == null) return 1; if (y == null) return -1; return (x > y ? 1 : -1) * state.dir; });
      $("tbody", root).innerHTML = body();
    }));
  });
  const head = cols.map((c, i) => `<th class="${c.num ? "num" : ""}" data-i="${i}" title="${esc(c.tip || "sort")}">${esc(c.label ?? (typeof c.k === "string" ? c.k.replace(/_/g, " ") : ""))}${c.tip ? " ⓘ" : ""}</th>`).join("");
  const more = rows.length > max ? `<div class="muted small">showing ${max} of ${rows.length}</div>` : "";
  return `<div class="tbl-wrap" id="${id}" style="${opts.height ? `max-height:${opts.height}px` : ""}"><table class="tbl"><thead><tr>${head}</tr></thead><tbody>${body()}</tbody></table></div>${more}`;
}
function autoCols(rows) {
  if (!rows.length) return [];
  return Object.keys(rows[0]).filter((k) => !k.endsWith("_handle")).map((k) => {
    const sample = rows.find((r) => r[k] !== null && r[k] !== undefined)?.[k];
    return { k, num: typeof sample === "number", badge: ["status", "decision", "severity", "priority", "tier", "sla", "checks"].includes(k) };
  });
}
const autoTable = (rows, opts = {}) => table(rows || [], autoCols(rows || []), opts);

// ---------------------------------------------------------------- charts: fixed categorical order, one axis, hover on
// dark steps of the validated categorical order (all checks pass on the #0f0f0f chart surface)
// green-first order, validated on the dark panel (#0d0d0d): adjacent CVD ΔE ≥ 10.1, normal-vision ΔE ≥ 22
const PALETTE = ["#00a888", "#e76624", "#338ced", "#d28e05", "#e24d8b", "#0aac23", "#9887ef", "#eb6263"];
const C = {
  s1: PALETTE[0], s2: PALETTE[1], s3: PALETTE[2], s4: PALETTE[3], band: "rgba(231,102,36,.22)",
  surface: "#0f0f0f", grid: "#232323", axis: "#3a3a3a", text: "#9c9c9c", ink: "#efefef", muted: "#555555", tipBg: "#161616",
  accent: "#52ffa8", critical: "#dc3c3d", scene: "rgba(255,255,255,.02)",
  seq: [[0, "#06281f"], [0.35, "#04614d"], [0.7, "#00a888"], [1, "#a3f0d9"]], // dark surface: low recedes, high is bright
  fill: PALETTE.map((h) => `${h}26`), // ~15% tints of each series, for diagram boxes
  hover: { bgcolor: "#161616", bordercolor: "#333333", font: { color: "#efefef" } },
};
function plot(node, traces, layout = {}) {
  if (!node) return;
  const base = {
    margin: { l: 56, r: 16, t: 8, b: 40 }, paper_bgcolor: "rgba(0,0,0,0)", plot_bgcolor: "rgba(0,0,0,0)",
    font: { family: getComputedStyle(document.documentElement).fontFamily, size: 12, color: C.text },
    legend: { orientation: "h", y: 1.12, x: 0 }, hovermode: "x unified",
    hoverlabel: C.hover, modebar: { bgcolor: "rgba(0,0,0,0)", color: "#6b6b6b", activecolor: C.ink },
  };
  const ax = (o) => ({ gridcolor: C.grid, linecolor: C.axis, zeroline: false, automargin: true, ...(o || {}) });
  try {
    Plotly.react(node, traces, { ...base, ...layout, xaxis: ax(layout.xaxis), yaxis: ax({ rangemode: "tozero", ...(layout.yaxis || {}) }) },
      { displaylogo: false, responsive: true, modeBarButtonsToRemove: ["lasso2d", "select2d", "autoScale2d"] });
  } catch (err) {
    console.error(err);
    node.innerHTML = `<div class="empty">Could not draw this chart (${esc(err.message || err)}). The numbers are in the table view.</div>`;
  }
}

// ---------------------------------------------------------------- live events (SSE)
const Live = { listeners: new Set(), es: null, down: false, tries: 0, bannerT: null };
function onEvent(fn) { Live.listeners.add(fn); return () => Live.listeners.delete(fn); }
const emitLive = (e) => Live.listeners.forEach((fn) => { try { fn(e); } catch (err) { console.error(err); } });
function liveBanner(show) {
  let b = $("#offline");
  if (!b) {
    b = document.createElement("div");
    b.id = "offline"; b.className = "offline"; b.setAttribute("role", "status");
    b.innerHTML = `<span class="spin"></span><span>Lost the live connection to the harness. Reconnecting…</span><button class="ghost" id="offline-retry">Retry now</button>`;
    document.body.appendChild(b);
    $("#offline-retry", b).addEventListener("click", () => { Live.tries = 0; connectEvents(); });
  }
  b.classList.toggle("show", show);
}
function connectEvents() {
  if (Live.es) { Live.es.onerror = null; Live.es.close(); }
  const es = new EventSource("/api/events?replay=0");
  Live.es = es;
  const dot = $("#live-dot");
  es.onopen = () => {
    dot && dot.classList.add("live");
    clearTimeout(Live.bannerT);
    liveBanner(false);
    if (Live.down) emitLive({ event: "live/reconnected" }); // events were missed while away: let the views resync
    Live.down = false; Live.tries = 0;
  };
  es.onerror = () => {
    dot && dot.classList.remove("live");
    if (!Live.down) { Live.down = true; clearTimeout(Live.bannerT); Live.bannerT = setTimeout(() => Live.down && liveBanner(true), 2500); }
    if (es.readyState === EventSource.CLOSED) { // the browser gave up: retry ourselves, backing off to 15s
      const wait = Math.min(15000, 1000 * 2 ** Live.tries++);
      setTimeout(() => { if (Live.es === es) connectEvents(); }, wait);
    }
  };
  es.onmessage = (m) => {
    let e;
    try { e = JSON.parse(m.data); } catch { return; }
    emitLive(e);
  };
}
