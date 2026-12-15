/* Schedules tab of the Data & plugins drawer: see every scheduled job (here or on Databricks), add or change one with a
   preview of exactly what will run and when, pause / resume, run now, read its runs, delete. The agent does the same
   through its tools (plan_job / schedule_job ...); both use /api/jobs. */
"use strict";

const J = { view: "list", data: null, form: null, plan: null, busy: false, runs: {}, open: null, confirm: null, inc: null, live: {}, incId: null, incData: null, showResolved: false };
const SINK_PLUGIN = { azure_devops: "incidents.azure_devops", webhook: "incidents.webhook" };
const TZ = (() => { try { return Intl.DateTimeFormat().resolvedOptions().timeZone || "UTC"; } catch { return "UTC"; } })();
const PRESETS = [
  ["Mondays 06:00", { cron: "0 6 * * MON" }], ["Weekdays 07:00", { cron: "0 7 * * 1-5" }], ["Daily 02:00", { cron: "0 2 * * *" }],
  ["1st of month 05:00", { cron: "0 5 1 * *" }], ["Every hour", { every: "1h" }], ["Every 15 min", { every: "15m" }],
];
const WHAT = [["playbook", "A playbook"], ["tool", "A tool"], ["code", "Job code"], ["agent_task", "Ask the agent"]];
const jwhen = (iso) => { if (!iso) return "—"; const d = new Date(iso); return isNaN(d) ? esc(iso) : d.toLocaleString(undefined, { weekday: "short", month: "short", day: "numeric", hour: "2-digit", minute: "2-digit" }); };

async function jobsRefresh() {
  const [jobs, inc] = await Promise.allSettled([api("/api/jobs", { timeout: 20000 }), api("/api/incidents?status=all&limit=40", { timeout: 20000 })]);
  if (jobs.status === "fulfilled") J.data = jobs.value;
  else { toast(jobs.reason.message, 5000); J.data = J.data || { jobs: [], targets: [], playbooks: [], connections: [] }; }
  J.inc = inc.status === "fulfilled" ? inc.value : null; // null: the incidents plugin is off
}

// ------------------------------------------------------------------------------------------------ incidents
const sevBadge = (s) => badge(s, s === "high" ? "high" : s === "medium" ? "medium" : "low");
function deliveryHtml(d) {
  if (d.status === "sent") return d.url ? `<a href="${esc(d.url)}" target="_blank" rel="noopener">${esc(d.label)}: ${esc(d.ref || "sent")} ↗</a>` : `${esc(d.label)}: ${esc(d.ref || "sent")}`;
  return `<span class="${d.status === "failed" ? "bad-t" : "muted"}">${esc(d.label)}: ${esc(d.status)}</span>`;
}
function sinksLine(sinks) {
  if (!sinks?.length) return `<span class="muted">Incidents stay here. To file them in <b>Azure DevOps</b> or post them to <b>Slack / Teams</b>, switch on <a data-j="sink-setup" data-id="azure_devops">incidents.azure_devops</a> or <a data-j="sink-setup" data-id="webhook">incidents.webhook</a> in Plugins.</span>`;
  return `Sent to ${sinks.map((s) => `<span class="sinkc">${esc(s.label)} ${s.configured ? `<a data-j="sink-test" data-id="${esc(s.id)}">test</a>` : `<a data-j="sink-setup" data-id="${esc(s.id)}">set up</a>`}</span>`).join(" ")}`;
}
function incidentsHtml() {
  const I = J.inc;
  if (!I) return "";
  const active = I.incidents.filter((i) => i.status !== "resolved"), resolved = I.incidents.filter((i) => i.status === "resolved");
  const card = (i) => `<div class="icard sev-${esc(i.severity)} ${i.status === "resolved" ? "done" : ""}">
      <div class="imain"><div class="cn">${sevBadge(i.severity)} <a data-j="inc" data-id="${esc(i.id)}" class="ititle">${esc(i.title)}</a></div>
        <div class="jmeta"><span>${badge(i.status)}</span><span>job ${esc(i.job_name)}</span><span>${i.occurrences > 1 ? `${i.occurrences}× · ` : ""}last ${jwhen(i.last_seen)}</span>
          ${(i.deliveries || []).map((d) => `<span>${deliveryHtml(d)}</span>`).join("")}</div></div>
      <div class="ca"><button data-j="inc" data-id="${esc(i.id)}">Report</button>${i.status === "open" ? `<button data-j="inc-ack" data-id="${esc(i.id)}">Acknowledge</button>` : ""}
        ${i.status !== "resolved" ? `<button data-j="inc-resolve" data-id="${esc(i.id)}">Resolve</button>` : ""}</div></div>`;
  return `<div class="dsec incs"><div class="dsec-h"><h3>Incidents</h3>${active.length ? badge(active.some((i) => i.severity === "high") ? "high" : "medium", `${active.length} active`) : badge("ok", "none active")}<span class="spacer"></span>
      ${resolved.length ? `<a data-j="inc-toggle-resolved">${J.showResolved ? "hide" : "show"} ${resolved.length} resolved</a>` : ""}</div>
    <p class="muted small" style="margin:0 0 10px">Every tool call a job makes is monitored. A failed run, or a failed call inside one, opens an incident with a report; the same failure again counts on it, and the job's next clean run resolves it. ${sinksLine(I.sinks)}</p>
    ${active.map(card).join("") || `<div class="empty small">No active incidents: every recent run went through cleanly.</div>`}
    ${J.showResolved ? resolved.map(card).join("") : ""}</div>`;
}
function incidentViewHtml() {
  const D = J.incData, back = `<div class="crumbs"><a data-j="inc-back">← Schedules</a></div>`;
  if (!D) return back + `<div class="testing"><span class="spin"></span> Loading the incident…</div>`;
  const i = D.incident, sinks = J.inc?.sinks || [];
  const unsent = sinks.filter((s) => s.configured && !(i.deliveries || []).some((d) => d.sink === s.id && d.status === "sent"));
  return `${back}<div class="dsec-h inc-h">${sevBadge(i.severity)} ${badge(i.status)}<h3>${esc(i.title)}</h3></div>
    <div class="factions inc-actions">${i.status === "open" ? `<button data-j="inc-ack" data-id="${esc(i.id)}">Acknowledge</button>` : ""}
      ${i.status !== "resolved" ? `<button class="primary" data-j="inc-resolve" data-id="${esc(i.id)}">Resolve</button>` : `<button data-j="inc-reopen" data-id="${esc(i.id)}">Reopen</button>`}
      ${unsent.map((s) => `<button data-j="inc-send" data-id="${esc(i.id)}" data-sink="${esc(s.id)}">Send to ${esc(s.label)}</button>`).join("")}
      <a class="btnlike" href="/api/incidents/${encodeURIComponent(i.id)}/report.md" download>Download report (.md)</a>
      ${i.session_id ? `<button data-j="inc-session" data-id="${esc(i.session_id)}">Open the agent's conversation</button>` : ""}<span class="spacer"></span>
      <button data-j="inc-job" data-id="${esc(i.job_id)}">Run the job again</button></div>
    ${(i.deliveries || []).length ? `<div class="jmeta" style="margin:4px 0 10px">${i.deliveries.map((d) => `<span>${deliveryHtml(d)}${d.error ? ` <span class="muted">(${esc(d.error)})</span>` : ""}</span>`).join("")}</div>` : ""}
    <div class="inc-report md">${md(D.report_markdown.split("\n").slice(3).join("\n"))}</div>`;
}
async function openIncident(id) {
  J.view = "incident"; J.incId = id; J.incData = null;
  if (S.tab !== "schedules" || !$("#drawer").classList.contains("open")) openSettings("schedules"); else jobsRender();
  try { J.incData = await api(`/api/incidents/${encodeURIComponent(id)}`); } catch (e) { toast(e.message, 5000); J.view = "list"; }
  if (S.tab === "schedules") jobsRender();
}
window.openIncident = openIncident;
document.addEventListener("click", (e) => {
  const a = e.target.closest && e.target.closest("[data-inc]");
  if (a) { e.preventDefault(); openIncident(a.dataset.inc); }
});
function liveLine(j) {
  const L = J.live[j.id] || (j.live ? { calls: j.live.calls, failed: j.live.failed, tool: j.live.last, waiting: j.live.waiting } : null);
  if (!j.running) return "";
  const W = L && L.waiting;
  if (W) return `<div class="jlive wait">⏸ waiting for approval: <span class="mono">${esc(W.tool || "a tool")}</span>${W.risk ? ` <span class="tag">${esc(W.risk)}</span>` : ""}
    · ${L.calls} tool call${L.calls === 1 ? "" : "s"} so far <span class="spacer"></span>
    ${W.approval_id ? `<button data-j="appr-yes" data-id="${esc(W.approval_id)}" data-job="${esc(j.id)}">Approve</button><button data-j="appr-no" data-id="${esc(W.approval_id)}" data-job="${esc(j.id)}">Reject</button>` : ""}</div>`;
  return `<div class="jlive"><span class="spin sm"></span> running · ${L ? `${L.calls} tool call${L.calls === 1 ? "" : "s"}${L.failed ? ` · <span class="bad-t">${L.failed} failed</span>` : ""}${L.tool ? ` · last <span class="mono">${esc(L.tool)}</span> ${L.ok === false ? "✕" : L.ok ? "✓" : ""}` : ""}` : "starting…"}</div>`;
}

// ------------------------------------------------------------------------------------------------ list
function jobsListHtml() {
  const D = J.data;
  if (!D) return `<div class="testing"><span class="spin"></span> Loading schedules…</div>`;
  const runner = D.local_runner === "this process" ? badge("ok", "this server runs local jobs") : D.local_runner === "another harness process" ? badge("info", "another server runs local jobs")
    : badge("warning", "local jobs run only while tsh serve is up");
  const cards = D.jobs.map((j) => {
    const last = j.last_run, open = J.open === j.id, conf = J.confirm === j.id;
    return `<div class="jcard ${j.enabled ? "" : "off"}">
      <div class="jmain"><div class="cn">${esc(j.name)} <span class="tag">${esc(j.target_label || j.target)}</span> ${j.enabled ? "" : badge("paused", "paused")} ${j.running ? badge("running", "running") : ""}</div>
        <div class="jwhat">${esc(j.what)}</div>
        <div class="jmeta"><span>🕒 ${esc(j.when || "")}</span>${j.enabled && (j.next_runs || []).length ? `<span>next ${jwhen(j.next_runs[0])}</span>` : ""}
          <span>last ${last ? badge(last.status) + " " + jwhen(last.started) : "never"}</span>${last?.tools ? `<span>${last.tools.calls} tool call${last.tools.calls === 1 ? "" : "s"}${last.tools.failed ? `, <span class="bad-t">${last.tools.failed} failed</span>` : ""}</span>` : ""}
          ${last?.incident_id ? `<a data-inc="${esc(last.incident_id)}">incident ↗</a>` : ""}${j.remote?.url ? `<a href="${esc(j.remote.url)}" target="_blank" rel="noopener">Databricks job ↗</a>` : ""}</div>${liveLine(j)}</div>
      <div class="ca"><button data-j="run" data-id="${esc(j.id)}" ${j.running ? "disabled" : ""}>Run now</button>
        <button data-j="toggle" data-id="${esc(j.id)}">${j.enabled ? "Pause" : "Resume"}</button>
        <button data-j="runs" data-id="${esc(j.id)}">${open ? "Hide runs" : "Runs"}</button>
        <button data-j="edit" data-id="${esc(j.id)}">Edit</button>
        <button class="danger" data-j="ask-del" data-id="${esc(j.id)}" title="Delete this job">✕</button></div>
      ${conf ? `<div class="banner note jconfirm">ⓘ <div style="flex:1">Delete <b>${esc(j.name)}</b>${j.remote ? " and its Databricks job" : ""}? Its run history stays in the log.</div>
        <button data-j="no-del" data-id="${esc(j.id)}">Cancel</button><button class="primary danger-fill" data-j="del" data-id="${esc(j.id)}">Delete</button></div>` : ""}
      ${open ? `<div class="jruns">${J.runs[j.id] ? runsTable(J.runs[j.id]) : `<div class="testing"><span class="spin"></span> Reading runs…</div>`}</div>` : ""}
    </div>`;
  }).join("");
  return `${incidentsHtml()}<div class="dsec"><div class="dsec-h"><h3>Scheduled jobs</h3>${runner}<span class="spacer"></span><button class="primary" data-j="new">＋ New schedule</button></div>
    <p class="muted small" style="margin:0 0 12px">Run a playbook, a tool, job code (Python / PySpark / SQL) or a request to the agent on a schedule: here in this harness,
      or deployed as a <b>Databricks Job</b> through a Databricks connection (it then runs even when this harness is off). You can also just ask the agent.</p>
    ${cards || `<div class="empty">No schedules yet. Try “Mondays 06:00 → weekly_forecast”, or ask the agent: <i>schedule the weekly forecast every Monday at 6 on Databricks</i>.</div>`}</div>`;
}

// ------------------------------------------------------------------------------------------------ form
function jobsNewForm(job) {
  const a = job?.action || {};
  const kind = a.playbook ? "playbook" : a.tool ? "tool" : a.code ? "code" : a.agent_task ? "agent_task" : "playbook";
  J.form = {
    id: job?.id || null, name: job?.name || "", description: job?.description || "", kind,
    playbook: a.playbook || J.data?.playbooks?.[0]?.name || "weekly_forecast", tool: a.tool || "", code: a.code || "", language: a.language || "python",
    agent_task: a.agent_task || "", params: a.params && Object.keys(a.params).length ? JSON.stringify(a.params, null, 2) : "",
    cron: job ? job.cron || "" : "0 6 * * MON", every: job?.every || "", timezone: job?.timezone || TZ, target: job?.target || "local",
    options: { ...(job?.target_options || {}) }, enabled: job ? job.enabled : true, advanced: false, error: null,
  };
  J.plan = null; J.view = "form";
}
function jobsReadForm() {
  const F = J.form, b = $("#dbody");
  $$("[data-f]", b).forEach((el) => { F[el.dataset.f] = el.type === "checkbox" ? el.checked : el.value; });
  $$("[data-o]", b).forEach((el) => {
    const v = el.type === "checkbox" ? el.checked : el.type === "number" ? (el.value === "" ? null : Number(el.value)) : el.value;
    F.options[el.dataset.o] = v;
  });
}
function jobsSpec() {
  const F = J.form;
  let params = {};
  if (F.params.trim()) { try { params = JSON.parse(F.params); } catch { throw new Error("Parameters must be JSON, e.g. {\"h\": 12}"); } }
  const action = { params };
  if (F.kind === "playbook") action.playbook = F.playbook;
  else if (F.kind === "tool") action.tool = F.tool.trim();
  else if (F.kind === "code") { action.code = F.code; action.language = F.language; }
  else action.agent_task = F.agent_task;
  const opts = Object.fromEntries(Object.entries(F.options).filter(([, v]) => v !== "" && v !== null && v !== undefined));
  return { spec: { name: F.name.trim() || "Untitled job", description: F.description, action, cron: F.cron.trim() || null, every: F.every.trim() || null,
    timezone: F.timezone || "UTC", target: F.target, target_options: F.target === "local" ? (opts.timeout_minutes ? { timeout_minutes: opts.timeout_minutes } : {}) : opts, enabled: !!F.enabled }, job_id: F.id };
}
function optFieldHtml(o, F) {
  if (o.when && Object.entries(o.when).some(([k, v]) => (F.options[k] ?? J.data.targets.find((t) => t.id === F.target)?.options.find((x) => x.key === k)?.default) !== v)) return "";
  const v = F.options[o.key] ?? o.default ?? "";
  let input;
  if (o.kind === "select") input = `<select class="in" data-o="${esc(o.key)}">${o.options.map(([val, lab]) => `<option value="${esc(val)}" ${val === v ? "selected" : ""}>${esc(lab)}</option>`).join("")}</select>`;
  else if (String(o.kind || "").startsWith("connection:")) {
    const kind = o.kind.split(":")[1], cs = (J.data.connections || []).filter((c) => c.kind === kind);
    input = cs.length ? `<select class="in" data-o="${esc(o.key)}"><option value="">choose…</option>${cs.map((c) => `<option ${c.name === v ? "selected" : ""}>${esc(c.name)}</option>`).join("")}</select>`
      : `<div class="small muted">No ${esc(kind)} connection yet: <a data-j="add-conn">add one in Data connections</a>.</div>`;
  } else if (o.kind === "bool") input = `<label class="chk"><input type="checkbox" data-o="${esc(o.key)}" ${v ? "checked" : ""}> ${esc(o.help || "")}</label>`;
  else input = `<input class="in" data-o="${esc(o.key)}" type="${o.kind === "number" ? "number" : "text"}" value="${esc(v)}" placeholder="${esc(o.placeholder || "")}" spellcheck="false">`;
  return `<div class="field ${o.kind === "bool" || /wheel|home|notify|connection/.test(o.key) ? "wide" : ""}"><label>${esc(o.label)}${o.required ? ' <span class="req">*</span>' : ""}</label>${input}
    ${o.help && o.kind !== "bool" ? `<div class="fh">${esc(o.help)}</div>` : ""}</div>`;
}
function jobsFormHtml() {
  const F = J.form, D = J.data, P = J.plan;
  const target = D.targets.find((t) => t.id === F.target) || D.targets[0];
  const opts = (target?.options || []).filter((o) => F.advanced || !o.advanced);
  const pb = D.playbooks.find((p) => p.name === F.playbook);
  const whatField = {
    playbook: `<div class="field wide"><label>Playbook</label><select class="in" data-f="playbook">${D.playbooks.map((p) => `<option value="${esc(p.name)}" ${p.name === F.playbook ? "selected" : ""}>${esc(p.name)}</option>`).join("")}</select>
      ${pb ? `<div class="fh">${esc(pb.description || "")}</div>` : ""}</div>`,
    tool: `<div class="field wide"><label>Tool</label><input class="in" data-f="tool" value="${esc(F.tool)}" placeholder="scan_exceptions, match_invoices, monitor_forecasts, diagnose_data_layout…" spellcheck="false"></div>`,
    code: `<div class="field"><label>Language</label><select class="in" data-f="language">${[["python", "Python"], ["pyspark", "PySpark (Databricks)"], ["sql", "SQL (Databricks)"]].map(([v, l]) => `<option value="${v}" ${v === F.language ? "selected" : ""}>${l}</option>`).join("")}</select></div>
      <div class="field wide"><label>Code</label><textarea class="in code-in" data-f="code" rows="10" spellcheck="false" placeholder="# checked before saving: no shell calls, no hard-coded secrets, no DROP / DELETE without WHERE">${esc(F.code)}</textarea>
      <div class="fh">Ask the agent to write it (“write a Spark job that…”); it fixes skew and partitioning for you.</div></div>`,
    agent_task: `<div class="field wide"><label>Request for the agent</label><input class="in" data-f="agent_task" value="${esc(F.agent_task)}" placeholder="Summarize this week's new exceptions and draft POs for the critical ones"><div class="fh">Runs in this harness only.</div></div>`,
  }[F.kind];
  const presetOn = (p) => (p.cron ? F.cron === p.cron && !F.every : F.every === p.every && !F.cron);
  return `<div class="crumbs"><a data-j="home">← Schedules</a></div>
    <div class="dsec-h"><h3>${F.id ? "Change schedule" : "New schedule"}</h3></div>
    <div class="form">
      <div class="fgrid">
        <div class="field wide"><label>Name <span class="req">*</span></label><input class="in" data-f="name" value="${esc(F.name)}" placeholder="Weekly forecast"></div>
        <div class="field wide"><label>What runs</label><div class="seg">${WHAT.map(([k, l]) => `<button class="${F.kind === k ? "on" : ""}" data-kind="${k}">${l}</button>`).join("")}</div></div>
        ${whatField}
        ${F.kind !== "code" && F.kind !== "agent_task" ? `<div class="field wide"><label>Parameters (JSON, optional)</label><textarea class="in code-in" data-f="params" rows="3" spellcheck="false" placeholder='{"source": "connector:azure_lake", "object": "tables/sales", "h": 12}'>${esc(F.params)}</textarea></div>` : ""}
        <div class="field wide"><label>When</label><div class="presets">${PRESETS.map(([l, p], i) => `<button class="chip-s ${presetOn(p) ? "on" : ""}" data-preset="${i}">${esc(l)}</button>`).join("")}</div></div>
        <div class="field"><label>Cron (min hour day month weekday)</label><input class="in mono" data-f="cron" value="${esc(F.cron)}" placeholder="0 6 * * MON" spellcheck="false"></div>
        <div class="field"><label>…or every</label><input class="in mono" data-f="every" value="${esc(F.every)}" placeholder="15m · 6h · 1d" spellcheck="false"></div>
        <div class="field"><label>Timezone</label><input class="in" data-f="timezone" value="${esc(F.timezone)}" list="tzs" spellcheck="false">
          <datalist id="tzs">${["UTC", TZ, "Asia/Kolkata", "Europe/London", "Europe/Berlin", "America/New_York", "America/Chicago", "America/Los_Angeles", "Asia/Singapore"].filter((x, i, a) => a.indexOf(x) === i).map((z) => `<option value="${esc(z)}">`).join("")}</datalist></div>
        <div class="field"><label>Where it runs</label><select class="in" data-f="target">${D.targets.map((t) => `<option value="${esc(t.id)}" ${t.id === F.target ? "selected" : ""}>${esc(t.label)}</option>`).join("")}</select>
          <div class="fh">${esc(target?.description || "")}</div></div>
        ${opts.map((o) => optFieldHtml(o, F)).join("")}
        <div class="field wide"><label class="chk"><input type="checkbox" data-f="enabled" ${F.enabled ? "checked" : ""}> Enabled (runs on schedule)</label></div>
      </div>
      ${(target?.options || []).some((o) => o.advanced) ? `<a class="adv-toggle" data-j="adv">${F.advanced ? "▾ Hide advanced" : "▸ Advanced settings"}</a>` : ""}
      ${J.busy ? `<div class="testing"><span class="spin"></span> ${esc(J.busy)} <div class="scanbar"></div></div>` : ""}
      ${F.error ? `<div class="banner warn">▲ <div>${esc(F.error)}</div></div>` : ""}
      ${P ? `<div class="jplan">${JOB_VIEWS.job_plan(P)}</div>` : ""}
      <div class="factions"><span class="spacer"></span><button data-j="preview" ${J.busy ? "disabled" : ""}>Preview</button>
        <button class="primary" data-j="save" ${J.busy ? "disabled" : ""}>${F.id ? "Save changes" : "Save schedule"}${F.target === "databricks" ? " & deploy" : ""}</button></div>
    </div>`;
}

// ------------------------------------------------------------------------------------------------ render + actions
function jobsRender() {
  const body = $("#dbody");
  // fade in when the view changes; a live refresh of the same view (job/progress events) must not blink
  const key = `${J.view}|${J.view === "incident" ? J.incId : ""}`;
  body.classList.toggle("still", key === J._rkey); J._rkey = key;
  body.innerHTML = J.view === "form" && J.form && J.data ? jobsFormHtml() : J.view === "incident" ? incidentViewHtml() : jobsListHtml();
  $$("[data-j]", body).forEach((el) => el.addEventListener("click", (e) => { e.preventDefault(); jobsAction(el.dataset.j, el.dataset.id, el); }));
  $$("[data-kind]", body).forEach((el) => el.addEventListener("click", (e) => { e.preventDefault(); jobsReadForm(); J.form.kind = el.dataset.kind; J.plan = null; jobsRender(); }));
  $$("[data-preset]", body).forEach((el) => el.addEventListener("click", (e) => {
    e.preventDefault(); jobsReadForm(); const p = PRESETS[+el.dataset.preset][1]; J.form.cron = p.cron || ""; J.form.every = p.every || ""; J.plan = null; jobsRender();
  }));
  const tgt = $("[data-f=target]", body);
  if (tgt) tgt.addEventListener("change", () => { jobsReadForm(); J.plan = null; jobsRender(); });
  $$("select[data-o]", body).forEach((el) => el.addEventListener("change", () => { jobsReadForm(); jobsRender(); }));
}
async function jobsAction(act, id, el) {
  const go = async (label, fn) => {
    J.busy = label; if (J.view === "form") jobsRender();
    try { return await fn(); } catch (e) { if (J.view === "form") J.form.error = e.message; else toast(e.message, 6000); return null; } finally { J.busy = false; }
  };
  if (act === "new") { jobsNewForm(null); return jobsRender(); }
  if (act === "inc") return openIncident(id);
  if (act === "appr-yes" || act === "appr-no") {
    const yes = act === "appr-yes";
    if (el) el.disabled = true;
    const r = await go(yes ? "approving" : "rejecting", () => api(`/api/approvals/${encodeURIComponent(id)}`, { body: { approve: yes, by: "web" } }));
    if (r) { const jl = J.live[el?.dataset.job]; if (jl) jl.waiting = null; toast(yes ? "Approved: the job continues" : "Rejected: the step is skipped or the run fails", 4000); }
    return jobsRefresh();
  }
  if (act === "inc-back") { J.view = "list"; J.incData = null; await jobsRefresh(); return jobsRender(); }
  if (act === "inc-toggle-resolved") { J.showResolved = !J.showResolved; return jobsRender(); }
  if (act === "inc-ack" || act === "inc-resolve" || act === "inc-reopen") {
    const status = { "inc-ack": "acknowledged", "inc-resolve": "resolved", "inc-reopen": "open" }[act];
    const r = await go("", () => api(`/api/incidents/${encodeURIComponent(id)}/status`, { body: { status } }));
    if (r) toast(`Incident ${status}`);
    await jobsRefresh();
    if (J.view === "incident") return openIncident(id);
    return jobsRender();
  }
  if (act === "inc-send") {
    const sink = el?.dataset?.sink || "";
    const r = await go("", () => api(`/api/incidents/${encodeURIComponent(id)}/send`, { body: { sink }, timeout: 60000 }));
    if (r) { const d = (r.incident.deliveries || []).find((x) => x.sink === sink); toast(d ? `${d.label}: ${d.ref || d.status}${d.error ? " · " + d.error : ""}` : "Sent", 6000); }
    await jobsRefresh(); return openIncident(id);
  }
  if (act === "inc-session") { closeSettings(); return openSession(id); }
  if (act === "inc-job") { J.view = "list"; await jobsRefresh(); jobsRender(); return jobsAction("run", id); }
  if (act === "sink-setup") { S.tab = "plugins"; openSettings("plugins"); return window.PluginConfig.open(SINK_PLUGIN[id] || id); }
  if (act === "sink-test") {
    const r = await go("", () => api(`/api/incidents/sinks/${encodeURIComponent(id)}/test`, { body: {}, timeout: 60000 }));
    if (r) toast(r.ok ? r.message : `${r.error}${r.hint ? " · " + r.hint : ""}`, 8000);
    return;
  }
  if (act === "home") { J.view = "list"; await jobsRefresh(); return jobsRender(); }
  if (act === "adv") { jobsReadForm(); J.form.advanced = !J.form.advanced; return jobsRender(); }
  if (act === "add-conn") { S.view = "pick"; return openSettings("connections"); }
  if (act === "edit") { const j = J.data.jobs.find((x) => x.id === id); jobsNewForm(j); return jobsRender(); }
  if (act === "ask-del") { J.confirm = id; return jobsRender(); }
  if (act === "no-del") { J.confirm = null; return jobsRender(); }
  if (act === "preview" || act === "save") {
    jobsReadForm(); J.form.error = null;
    let body;
    try { body = jobsSpec(); } catch (e) { J.form.error = e.message; return jobsRender(); }
    if (act === "preview") {
      J.plan = await go("Checking the schedule…", () => api("/api/jobs/plan", { body, timeout: 60000 }));
      return jobsRender();
    }
    const saved = await go(body.spec.target === "databricks" ? "Deploying to Databricks (building and uploading the harness package the first time)…" : "Saving…",
      () => api("/api/jobs", { body, timeout: 900000 }));
    if (!saved) return jobsRender();
    toast(`Saved: ${saved.name} · ${saved.when}`);
    J.view = "list"; J.plan = null; await jobsRefresh(); return jobsRender();
  }
  if (act === "toggle") {
    const j = J.data.jobs.find((x) => x.id === id);
    await go("", () => api(`/api/jobs/${encodeURIComponent(id)}/enabled`, { body: { enabled: !j.enabled } }));
    await jobsRefresh(); return jobsRender();
  }
  if (act === "run") {
    const r = await go("", () => api(`/api/jobs/${encodeURIComponent(id)}/run`, { body: {}, timeout: 120000 }));
    if (r) toast(r.url ? "Started on Databricks" : "Started: the result appears under Runs");
    J.open = id; J.runs[id] = null;
    await jobsRefresh(); jobsRender();
    return jobsLoadRuns(id);
  }
  if (act === "runs") {
    if (J.open === id) { J.open = null; return jobsRender(); }
    J.open = id; jobsRender(); return jobsLoadRuns(id);
  }
  if (act === "del") {
    const r = await go("", () => api(`/api/jobs/${encodeURIComponent(id)}`, { method: "DELETE" }));
    J.confirm = null; if (J.open === id) J.open = null; delete J.runs[id]; if (r) toast(r.remote_removed ? "Deleted (and its Databricks job)" : "Deleted");
    await jobsRefresh(); return jobsRender();
  }
}
async function jobsLoadRuns(id) {
  try { J.runs[id] = (await api(`/api/jobs/${encodeURIComponent(id)}/runs?limit=15`)).runs; }
  catch (e) { J.runs[id] = []; if (e.status === 404) { if (J.open === id) J.open = null; } else toast(e.message, 5000); }
  if (S.tab === "schedules" && J.open === id) jobsRender();
}

// live: tool calls of running jobs, incidents, runs finishing and jobs saved by the agent refresh the open tab
onEvent((e) => {
  const ev = e.event || "";
  if (ev === "incident/opened") toast(`${e.severity === "high" ? "🔴" : "🟠"} Incident: ${e.title}`, 7000);
  if (ev === "job/progress") {
    J.live[e.job_id] = e;
    if (S.tab === "schedules" && J.view === "list" && $("#drawer").classList.contains("open")) { clearTimeout(J._lt); J._lt = setTimeout(jobsRender, 120); }
    return;
  }
  if (ev === "job/finished") delete J.live[e.job_id];
  if (!/^(job|incident)\//.test(ev) || S.tab !== "schedules" || !$("#drawer").classList.contains("open") || J.view !== "list") return;
  clearTimeout(J._t);
  J._t = setTimeout(async () => {
    await jobsRefresh();
    if (J.open && !(J.data?.jobs || []).some((j) => j.id === J.open)) J.open = null;
    if (J.open) await jobsLoadRuns(J.open);
    if (S.tab === "schedules" && J.view === "list") jobsRender();
  }, 400);
});

window.Schedules = { async refresh() { J._rkey = null; if (J.view !== "form") await jobsRefresh(); else if (!J.data) await jobsRefresh(); }, render: jobsRender };
