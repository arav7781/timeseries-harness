/* Data & plugins drawer: add a data connection (ADLS Gen2, S3, GCS, Databricks, Snowflake, SQL…), test it, browse it,
   preview a table, map its columns to the time-series schema, validate it, then hand it to the agent.
   Secrets are typed once: the API stores them in .tsh/secrets.env and only ever returns "••••". */
"use strict";

const S = {
  tab: "connections", view: "list", providers: null, groups: [], conns: [], status: {},
  form: null, result: null, busy: false, browse: null, preview: null, mapping: null, validation: null, plugins: null, confirm: null,
};
const MASKED = "••••••••";
const FREQS = [["", "auto-detect"], ["D", "daily"], ["W-SUN", "weekly (ends Sunday)"], ["W-MON", "weekly (ends Monday)"], ["W-SAT", "weekly (ends Saturday)"], ["MS", "monthly"], ["QS", "quarterly"]];
const FORMAT_ICON = { folder: "DIR", delta: "Δ", parquet_dataset: "PQ", parquet: "PQ", csv: "CSV", excel: "XLS", json: "JSN", jsonl: "JSN", table: "TBL", view: "VW", catalog: "CAT", schema: "SCH", dataset: "DS", unknown: "?" };

// ============================================================================================ open / close
function openSettings(tab = "connections") {
  S.tab = tab;
  window.PluginConfig?.close();
  if (tab === "models") window.Models.reset();
  $("#drawer").classList.add("open"); $("#drawer").setAttribute("aria-hidden", "false");
  $("#scrim").hidden = false;
  $$("#dtabs .tab").forEach((t) => t.classList.toggle("on", t.dataset.tab === tab));
  if (tab === "connections" && !["form", "browse", "preview"].includes(S.view)) S.view = "list";
  refreshSettings();
}
function closeSettings() {
  $("#drawer").classList.remove("open"); $("#drawer").setAttribute("aria-hidden", "true");
  $("#scrim").hidden = true;
}
window.openSettings = openSettings;

async function refreshSettings() {
  $("#dbody").classList.remove("still"); // a tab or view change fades in (see jobsRender)
  try {
    if (S.tab === "schedules") { $("#dbody").innerHTML = `<div class="testing"><span class="spin"></span> Loading schedules…</div>`; await window.Schedules.refresh(); return window.Schedules.render(); }
    if (S.tab === "models") { if (!window.Models) return; await window.Models.refresh(); return window.Models.render(); }
    if (S.tab === "deploy") { window.Deploy.open(); window.Deploy.render(); await window.Deploy.refresh(); return window.Deploy.render(); }
    if (S.tab === "plugins") S.plugins = await api("/api/settings/plugins");
    else {
      if (!S.providers) { const p = await api("/api/settings/providers"); S.providers = p.providers; S.groups = p.groups; }
      if (S.view === "list") S.conns = (await api("/api/settings/connections")).connections;
    }
  } catch (e) { toast(e.message, 5000); }
  renderSettings();
}
const prov = (id) => (S.providers || []).find((p) => p.id === id) || { id, label: id, badge: id.slice(0, 3).toUpperCase(), color: "#475467", fields: [], driver: { installed: true } };
const logo = (p) => `<div class="plogo" style="--bc:${esc(p.color)}" title="${esc(p.label || "")}">${brandMark(p.id)}</div>`;

function renderSettings() {
  const body = $("#dbody");
  const key = [S.tab, S.view, S.browse?.name, S.browse?.prefix, S.preview?.object].join("|");
  if (key !== S._key) { body.scrollTop = 0; S._key = key; }
  body.classList.remove("still");
  if (S.tab === "schedules") return window.Schedules.render();
  if (S.tab === "models") return window.Models.render();
  if (S.tab === "deploy") return window.Deploy.render();
  if (S.tab === "plugins" && window.PluginConfig?.active()) { body.innerHTML = PluginConfig.html(); PluginConfig.bind(); return; }
  if (S.tab === "plugins") { body.innerHTML = pluginsHtml(); bindPlugins(); return; }
  const views = { list: listHtml, pick: pickHtml, form: formHtml, browse: browseHtml, preview: previewHtml };
  body.innerHTML = (views[S.view] || listHtml)();
  bindConnections();
}

// ============================================================================================ connections: list
function listHtml() {
  const cards = S.conns.map((c) => {
    const p = prov(c.provider), st = S.status[c.name];
    return `<div class="ccard"><div>${logo(p)}</div>
      <div style="min-width:0"><div class="cn">${esc(c.name)} <span class="tag">${esc(p.label)}</span> <span class="tag">${c.source === "ui" ? "added here" : "tsh.yaml"}</span>
        ${st ? (st.ok ? badge("ok", "connected") : `<span title="${esc(st.error || "")}">${badge("error", "failed")}</span>`) : ""}</div>
        <div class="cw" title="${esc(c.where)}">${esc(c.where)}</div></div>
      <div class="ca"><button data-act="test" data-n="${esc(c.name)}">Test</button><button data-act="browse" data-n="${esc(c.name)}">Browse</button>
        ${c.source === "ui" ? `<button data-act="edit" data-n="${esc(c.name)}">Edit</button><button class="danger" data-act="remove" data-n="${esc(c.name)}" title="Remove this connection">✕</button>` : ""}</div></div>`;
  }).join("");
  return `<div class="dsec"><div class="dsec-h"><h3>Data connections</h3><span class="spacer"></span><button class="primary" data-act="add">＋ Add connection</button></div>
    <p class="muted small" style="margin:0 0 12px">Connect the data the agent plans on: a data lake, a warehouse or a database. Credentials stay on this machine
      (<span class="mono">.tsh/secrets.env</span>); they are never shown again and never sent to the language model.</p>
    ${cards || `<div class="empty">No connections yet. Add Azure Data Lake, S3, Databricks, Snowflake or a database.</div>`}</div>`;
}

// ============================================================================================ connections: pick a provider
function pickHtml() {
  return `<div class="crumbs"><a data-act="home">← Connections</a></div><div class="dsec-h"><h3>Choose a data source</h3></div>
    ${S.groups.map((g) => `<div class="pgroup"><div class="lbl" style="margin:6px 0">${esc(g)}</div><div class="pgrid">
      ${S.providers.filter((p) => p.group === g).map((p, i) => `<button class="ptile" data-pick="${esc(p.id)}" style="animation:float-in .5s var(--ease) ${i * 0.04}s both">${logo(p)}
        <div><div class="pt">${esc(p.label)}</div><div class="ps">${esc(p.summary)}</div>
        <div class="pdrv">${p.driver.installed ? badge("ok", "ready") : `<span title="${esc(p.driver.install)}">${badge("warning", "driver needed")}</span>`}</div></div></button>`).join("")}
    </div></div>`).join("")}`;
}

// ============================================================================================ connections: form
function newForm(pid, existing) {
  const p = prov(pid), values = {};
  p.fields.forEach((f) => { if (f.default !== undefined && values[f.key] === undefined) values[f.key] = f.default; });
  if (existing) Object.assign(values, existing.values || {});
  S.form = { provider: pid, name: existing ? existing.name : suggestName(pid), editing: !!existing, values, secretsSet: existing?.secrets_set || [], advanced: false, errors: {} };
  S.result = null; S.view = "form";
}
function suggestName(pid) {
  const base = { adls: "azure_lake", s3: "s3_data", gcs: "gcs_data", local: "local_files", delta: "delta_lake" }[pid] || pid;
  let n = base, i = 2;
  while (S.conns.some((c) => c.name === n)) n = `${base}_${i++}`;
  return n;
}
function activeFields(p, values) {
  const auth = values.auth ?? p.fields.find((f) => f.key === "auth")?.default;
  const seen = new Set();
  return p.fields.filter((f) => !f.auth || f.auth.includes(auth)).filter((f) => (seen.has(f.key) ? false : seen.add(f.key)));
}
function fieldHtml(f, F) {
  const v = F.values[f.key];
  const saved = f.secret && F.secretsSet.includes(f.key);
  const id = `f_${f.key}`, bad = F.errors[f.key] ? " bad" : "";
  let input;
  if (f.type === "select") input = `<select class="in${bad}" id="${id}" data-k="${esc(f.key)}">${f.options.map((o) => `<option value="${esc(o.value)}" ${o.value === v ? "selected" : ""}>${esc(o.label)}</option>`).join("")}</select>`;
  else input = `<input class="in${bad}" id="${id}" data-k="${esc(f.key)}" type="${f.type === "password" ? "password" : f.type === "number" ? "number" : "text"}" autocomplete="off" spellcheck="false"
      value="${esc(f.secret && v === MASKED ? "" : v ?? "")}" placeholder="${esc(saved ? "saved — leave blank to keep" : f.placeholder || "")}">`;
  const wide = f.type === "select" || f.key === "path" || f.key === "root" || f.secret || /hostname|http_path|endpoint|staging|local_root/.test(f.key);
  return `<div class="field${wide ? " wide" : ""}"><label for="${id}">${esc(f.label)}${f.required && !saved ? ' <span class="req">*</span>' : ""}</label>${input}
    ${f.help ? `<div class="fh">${esc(f.help)}</div>` : ""}</div>`;
}
function formHtml() {
  const F = S.form, p = prov(F.provider);
  const fields = activeFields(p, F.values);
  const basic = fields.filter((f) => !f.advanced), adv = fields.filter((f) => f.advanced);
  const r = S.result;
  return `<div class="crumbs"><a data-act="${F.editing ? "home" : "add"}">← ${F.editing ? "Connections" : "Data sources"}</a></div>
    <div class="dsec-h">${logo(p)}<div><h3>${esc(p.label)}</h3><div class="muted small">${esc(p.summary)}</div></div></div>
    ${p.driver.installed ? "" : `<div class="banner warn">▲ <div><b>Driver not installed</b> (${esc(p.driver.missing.join(", "))}). Install it on the server machine:
      <div class="mono" style="margin-top:3px">${esc(p.driver.install)}</div>Run it in the project folder, then press Check again (no restart needed). You can save the connection now.</div>
      <button data-act="recheck">Check again</button></div>`}
    <div class="form">
      ${p.paste === "abfss" ? `<div class="paste"><input class="in" id="paste" placeholder="Paste a URL: abfss://container@account.dfs.core.windows.net/folder or https://account.blob.core.windows.net/container/folder"><button data-act="paste">Fill</button></div>` : ""}
      <div class="fgrid">
        <div class="field wide"><label for="f__name">Connection name <span class="req">*</span></label>
          <input class="in${F.errors._name ? " bad" : ""}" id="f__name" value="${esc(F.name)}" ${F.editing ? "readonly" : ""} spellcheck="false">
          <div class="fh">How you and the agent refer to it, e.g. “load weekly sales from <b>${esc(F.name || "azure_lake")}</b>”. Lowercase, digits and _.</div></div>
        ${basic.map((f) => fieldHtml(f, F)).join("")}
        ${F.advanced ? adv.map((f) => fieldHtml(f, F)).join("") : ""}
      </div>
      ${adv.length ? `<a class="adv-toggle" data-act="adv">${F.advanced ? "▾ Hide advanced" : "▸ Advanced settings"}</a>` : ""}
      ${S.busy ? `<div class="testing"><span class="spin"></span> ${esc(S.busy)} <div class="scanbar"></div></div>` : ""}
      ${r ? resultHtml(r) : ""}
      <div class="fh" style="margin-top:12px">🔒 Secrets are stored in <span class="mono">.tsh/secrets.env</span> (not in tsh.yaml) and never returned to the browser or the model.</div>
      <div class="factions"><span class="spacer"></span>
        <button data-act="test-draft" ${S.busy ? "disabled" : ""}>Test connection</button>
        <button class="primary" data-act="save" ${S.busy ? "disabled" : ""}>${F.editing ? "Save changes" : "Save connection"}</button></div>
    </div>`;
}
function resultHtml(r) {
  if (r.ok) {
    const objs = r.objects || [];
    const fm = [...new Set(objs.map((o) => o.format).filter(Boolean))];
    return `<div class="result ok"><div class="rh">✓ Connected${r.auth ? ` · ${esc(String(r.auth).replace(/_/g, " "))}` : ""}</div>
      <div class="small">${objs.length ? `Found ${objs.length}${objs.length >= 60 ? "+" : ""} item${objs.length === 1 ? "" : "s"}${fm.length ? ` (${esc(fm.join(", "))})` : ""}: ${esc(objs.slice(0, 6).map(objName).join(", "))}${objs.length > 6 ? "…" : ""}` : "Connected, but the location is empty."}</div></div>`;
  }
  return `<div class="result bad"><div class="rh">✕ Could not connect</div>${r.hint ? `<div class="small" style="margin-top:3px">${esc(r.hint)}</div>` : ""}<div class="err">${esc(r.error || "")}</div></div>`;
}
function readForm() {
  const F = S.form;
  const n = $("#f__name");
  if (n) F.name = n.value.trim();
  $$("#dbody [data-k]").forEach((el) => {
    const f = prov(F.provider).fields.find((x) => x.key === el.dataset.k);
    let v = el.value;
    if (f && f.type === "number" && v !== "") v = Number(v);
    if (f && f.secret && v === "" && F.secretsSet.includes(f.key)) v = MASKED;
    F.values[el.dataset.k] = v;
  });
}
function checkForm() {
  const F = S.form, p = prov(F.provider), errs = {};
  if (!/^[a-z](?!.*__)[a-z0-9_]{1,39}$/.test(F.name)) errs._name = true;
  activeFields(p, F.values).forEach((f) => {
    const v = F.values[f.key];
    if (f.required && (v === undefined || v === null || String(v).trim() === "") && !(f.secret && F.secretsSet.includes(f.key))) errs[f.key] = true;
  });
  F.errors = errs;
  return !Object.keys(errs).length;
}
function payload() {
  const F = S.form, vals = {};
  activeFields(prov(F.provider), F.values).forEach((f) => { const v = F.values[f.key]; if (v !== undefined && v !== "") vals[f.key] = v; });
  return { name: F.name, provider: F.provider, values: vals, create: !F.editing };
}
function parseAzureUrl(u) {
  u = u.trim();
  let m = u.match(/^abfss?:\/\/([^@/]+)@([^./]+)\.(?:dfs|blob)\.[^/]+\/?(.*)$/i);
  if (m) return { container: m[1], account_name: m[2], path: m[3].replace(/\/+$/, "") };
  m = u.match(/^https?:\/\/([^./]+)\.(?:dfs|blob)\.core\.windows\.net\/([^/?]+)\/?([^?]*)/i);
  if (m) return { account_name: m[1], container: m[2], path: decodeURIComponent(m[3]).replace(/\/+$/, "") };
  return null;
}

// ============================================================================================ connections: browse
const objName = (o) => o.path || o.table || o.name || o.object || o.schema || o.catalog || o.dataset || "?";
function objKind(o) {
  if (o.catalog && !o.table) return "catalog";
  if (o.schema && !o.table) return "schema";
  if (o.dataset && !o.table) return "dataset";
  if (o.table && !o.path) return o.format === "delta" || o.version !== undefined ? "delta" : (o.type || "").toLowerCase().includes("view") ? "view" : "table";
  return o.format || (o.type === "directory" ? "folder" : "unknown");
}
const isContainer = (k) => ["folder", "catalog", "schema", "dataset"].includes(k);
function browseHtml() {
  const B = S.browse;
  const segs = (B.prefix || "").split("/").filter(Boolean);
  const crumbs = [`<a data-act="home">← Connections</a>`, `<a data-nav="">${esc(B.name)}</a>`,
    ...segs.map((s, i) => `<a data-nav="${esc(segs.slice(0, i + 1).join("/"))}">${esc(s)}</a>`)].join(" / ");
  const rows = (B.objects || []).map((o, i) => {
    const k = objKind(o), name = objName(o), short = name.split("/").pop();
    const meta = [o.size != null ? fmtBytes(o.size) : "", o.version != null ? `v${o.version}` : "", o.modified ? String(o.modified).slice(0, 10) : "",
      o.partition_columns && o.partition_columns.length ? `partitions: ${o.partition_columns.join(", ")}` : ""].filter(Boolean).join(" · ");
    return `<div class="erow" data-obj="${esc(name)}" data-kind="${esc(k)}" style="animation-delay:${Math.min(i, 20) * 0.02}s"><span class="ei ${esc(k)}">${esc(FORMAT_ICON[k] || "?")}</span>
      <span>${esc(short)}</span><span class="em">${esc(meta)}</span><span class="em">${isContainer(k) ? "open ›" : "preview ›"}</span></div>`;
  }).join("");
  return `<div class="crumbs">${crumbs}</div>
    <div class="dsec-h"><h3>Browse</h3><span class="muted small">Pick a table or file to preview it and check it fits the forecasting schema.</span></div>
    ${B.loading ? `<div class="testing"><span class="spin"></span> Listing… <div class="scanbar"></div></div>` : B.error ? resultHtml(B.error)
      : `<div class="explorer">${rows || `<div class="empty" style="border:none">Nothing here.</div>`}</div>`}`;
}
const fmtBytes = (n) => (n >= 1e9 ? (n / 1e9).toFixed(1) + " GB" : n >= 1e6 ? (n / 1e6).toFixed(1) + " MB" : n >= 1e3 ? (n / 1e3).toFixed(0) + " KB" : n + " B");
async function openBrowse(name, prefix = "") {
  S.view = "browse"; S.browse = { name, prefix, loading: true }; renderSettings();
  const r = await api(`/api/settings/connections/${encodeURIComponent(name)}/browse${prefix ? `?prefix=${encodeURIComponent(prefix)}` : ""}`).catch((e) => ({ ok: false, error: e.message }));
  if (S.browse.name !== name || S.browse.prefix !== prefix) return;
  S.browse = { name, prefix, objects: r.objects || [], error: r.ok === false ? r : null };
  renderSettings();
}

// ============================================================================================ connections: preview, mapping, validation
async function openPreview(name, object) {
  S.view = "preview"; S.preview = { name, object, loading: true }; S.validation = null; renderSettings();
  const r = await api(`/api/settings/connections/${encodeURIComponent(name)}/preview`, { body: { object } }).catch((e) => ({ ok: false, error: e.message }));
  S.preview = { name, object, ...r };
  S.mapping = r.ok ? { id_cols: r.mapping.id_cols || [], time_col: r.mapping.time_col || "", target_col: r.mapping.target_col || "", exog: r.mapping.exog || [], freq: "" } : null;
  renderSettings();
}
function roleOf(col) {
  const M = S.mapping || {};
  if ((M.id_cols || []).includes(col)) return "id";
  if (M.time_col === col) return "time";
  if (M.target_col === col) return "target";
  if ((M.exog || []).includes(col)) return "exog";
  return "";
}
function previewHtml() {
  const P = S.preview, B = S.browse;
  const back = `<div class="crumbs"><a data-act="home">← Connections</a> / <a data-nav="${esc(B && B.name === P.name ? B.prefix : "")}">${esc(P.name)}</a> / <b>${esc(P.object)}</b></div>`;
  if (P.loading) return back + `<div class="testing"><span class="spin"></span> Reading a sample… <div class="scanbar"></div></div>`;
  if (!P.ok) return back + resultHtml(P);
  const M = S.mapping, cols = P.columns.map((c) => c.name);
  const sel = (k, opts) => `<select class="in" data-map="${k}">${opts.map((o) => `<option value="${esc(o[0])}" ${String(M[k] ?? "") === o[0] ? "selected" : ""}>${esc(o[1])}</option>`).join("")}</select>`;
  const multi = (k) => `<div class="multi">${cols.map((c) => `<button data-multi="${k}" data-col="${esc(c)}" class="${(M[k] || []).includes(c) ? "on" : ""}">${esc(c)}</button>`).join("")}</div>`;
  const V = S.validation;
  return `${back}
    <div class="dsec-h"><h3>${esc(P.object.split("/").pop())}</h3>${P.format ? `<span class="tag">${esc(P.format)}</span>` : ""}${P.version != null ? `<span class="tag">version ${P.version}</span>` : ""}
      <span class="muted small">${P.rows_total != null ? `${fmt(P.rows_total)} rows · ` : ""}${cols.length} columns${P.partition_columns.length ? ` · partitioned by ${esc(P.partition_columns.join(", "))}` : ""}</span></div>
    <div class="sub-h">Columns <span class="muted" style="text-transform:none;letter-spacing:0;font-weight:400">(from the first ${fmt(P.rows_read)} rows)</span></div>
    <div class="colgrid">${P.columns.map((c, i) => `<div class="colc role-${roleOf(c.name)}" style="animation:float-in .4s var(--ease) ${Math.min(i, 24) * 0.02}s both" title="example: ${esc(c.example ?? "")}">
      <div class="cn2">${esc(c.name)}</div><div class="cm"><span class="kindc ${c.kind}">${esc(c.kind)}</span> · ${esc(c.dtype)}${c.nulls ? ` · ${c.null_pct}% empty` : ""} · ${fmt(c.distinct)} distinct</div></div>`).join("")}</div>
    <div class="sub-h" style="margin-top:16px">Map to the forecasting schema</div>
    <div class="form"><div class="mapgrid">
      <div class="field wide"><label>Series ID columns <span class="muted">(one series per combination, top level first)</span></label>${multi("id_cols")}</div>
      <div class="field"><label>Date column <span class="req">*</span></label>${sel("time_col", [["", "— choose —"], ...cols.map((c) => [c, c])])}</div>
      <div class="field"><label>Target (what to forecast) <span class="req">*</span></label>${sel("target_col", [["", "— choose —"], ...cols.map((c) => [c, c])])}</div>
      <div class="field"><label>Frequency</label>${sel("freq", FREQS)}</div>
      <div class="field wide"><label>Covariates known in advance <span class="muted">(price, promo…; optional)</span></label>${multi("exog")}</div>
    </div>
    ${S.busy ? `<div class="testing"><span class="spin"></span> ${esc(S.busy)} <div class="scanbar"></div></div>` : ""}
    <div class="factions"><span class="muted small">The guess comes from column names and types; change anything.</span><span class="spacer"></span>
      <button class="primary" data-act="validate" ${S.busy ? "disabled" : ""}>Validate schema</button></div></div>
    ${V ? validationHtml(V) : ""}
    <details style="margin-top:14px"><summary class="small muted">Sample rows (${Math.min(25, P.sample.length)})</summary><div style="margin-top:8px">${autoTable(P.sample, { height: 300 })}</div></details>`;
}
function validationHtml(V) {
  if (V.ok === false) return resultHtml(V);
  const icon = { ready: "✓", ready_with_fixes: "!", blocked: "✕" }[V.status];
  const st = V.stats || {};
  return `<div class="vstatus ${V.status}"><div class="vi">${icon}</div><div><div class="vh">${esc(V.headline)}</div>
      <div class="small muted">${V.passed} passed · ${V.warnings} warning${V.warnings === 1 ? "" : "s"} · ${V.failures} failed${st.series ? ` — ${fmt(st.series)} series, ${esc(st.start)} → ${esc(st.end)}, ${esc(st.freq_label || "")}` : ""}</div></div></div>
    <div class="checks">${V.checks.map((c, i) => `<div class="check ${c.status}" style="animation-delay:${i * 0.05}s"><span class="ck">${{ pass: "✓", warn: "!", fail: "✕" }[c.status]}</span>
      <span class="cl">${esc(c.label)}</span><span class="cmsg">${esc(c.message)}</span></div>`).join("")}</div>
    ${V.status !== "blocked" ? `<div class="factions"><span class="muted small">Next: let the agent load it, clean it and plan on it.</span><span class="spacer"></span>
      <button data-act="load">Load as dataset</button><button data-act="attach">Use in chat</button><button class="primary" data-act="plan">Plan on this data</button></div>` : ""}`;
}
function mappingArgs() {
  const M = S.mapping, a = [];
  if (M.id_cols.length) a.push(`id_cols=${JSON.stringify(M.id_cols)}`);
  if (M.time_col) a.push(`time_col='${M.time_col}'`);
  if (M.target_col) a.push(`target_col='${M.target_col}'`);
  if (M.exog.length) a.push(`exog=${JSON.stringify(M.exog)}`);
  if (M.freq) a.push(`freq='${M.freq}'`);
  return a.join(", ");
}
function mappingText() {
  const M = S.mapping;
  return `series by ${M.id_cols.join(" + ") || "(single series)"}, date '${M.time_col}', target '${M.target_col}'${M.exog.length ? `, covariates ${M.exog.join(", ")}` : ""}${M.freq ? `, frequency ${M.freq}` : ""}`;
}

// ============================================================================================ connections: events
function bindConnections() {
  const body = $("#dbody");
  $$("[data-act]", body).forEach((el) => el.addEventListener("click", () => connAction(el.dataset.act, el.dataset.n)));
  $$("[data-pick]", body).forEach((el) => el.addEventListener("click", () => { newForm(el.dataset.pick); renderSettings(); }));
  $$("[data-nav]", body).forEach((el) => el.addEventListener("click", () => openBrowse(S.preview && S.view === "preview" ? S.preview.name : S.browse.name, el.dataset.nav)));
  $$(".erow", body).forEach((el) => el.addEventListener("click", () => {
    const k = el.dataset.kind, B = S.browse;
    if (isContainer(k)) openBrowse(B.name, el.dataset.obj); else openPreview(B.name, el.dataset.obj);
  }));
  const auth = $('#dbody select[data-k="auth"]');
  if (auth) auth.addEventListener("change", () => { readForm(); S.result = null; renderSettings(); });
  $$("[data-map]", body).forEach((el) => el.addEventListener("change", () => { S.mapping[el.dataset.map] = el.value; S.validation = null; renderSettings(); }));
  $$("[data-multi]", body).forEach((el) => el.addEventListener("click", () => {
    const k = el.dataset.multi, c = el.dataset.col, arr = S.mapping[k];
    S.mapping[k] = arr.includes(c) ? arr.filter((x) => x !== c) : [...arr, c];
    if (k === "id_cols") S.mapping.exog = S.mapping.exog.filter((x) => x !== c);
    S.validation = null; renderSettings();
  }));
}
async function connAction(act, name) {
  if (act === "home") { S.view = "list"; return refreshSettings(); }
  if (act === "recheck") {
    readForm(); S.providers = null; await refreshSettings();
    const p = prov(S.form.provider);
    return toast(p.driver.installed ? "Driver found: ready to use" : "Still not installed", 3000);
  }
  if (act === "add") { S.view = "pick"; return renderSettings(); }
  if (act === "adv") { readForm(); S.form.advanced = !S.form.advanced; return renderSettings(); }
  if (act === "paste") {
    readForm();
    const parsed = parseAzureUrl($("#paste").value || "");
    if (!parsed) return toast("Not an ADLS URL: use abfss://container@account.dfs.core.windows.net/folder");
    Object.assign(S.form.values, parsed); return renderSettings();
  }
  if (act === "test") {
    S.status[name] = { ok: null }; toast(`Testing ${name}…`);
    const r = await api(`/api/settings/connections/${encodeURIComponent(name)}/test`, { body: {} }).catch((e) => ({ ok: false, error: e.message }));
    S.status[name] = r; toast(r.ok ? `${name}: connected` : `${name}: ${r.hint || r.error}`, r.ok ? 2600 : 7000);
    return renderSettings();
  }
  if (act === "browse") return openBrowse(name);
  if (act === "edit") { newForm(S.conns.find((c) => c.name === name).provider, S.conns.find((c) => c.name === name)); return renderSettings(); }
  if (act === "remove") {
    if (!confirm(`Remove the connection “${name}” and its saved secrets?`)) return;
    try { await api(`/api/settings/connections/${encodeURIComponent(name)}`, { method: "DELETE" }); toast(`Removed ${name}`); window.dispatchEvent(new Event("tsh:connections")); } catch (e) { toast(e.message, 5000); }
    return refreshSettings();
  }
  if (act === "test-draft" || act === "save") {
    readForm();
    if (!checkForm()) { renderSettings(); return toast("Fill in the highlighted fields"); }
    S.busy = act === "save" ? "Saving and testing…" : "Testing the connection…"; S.result = null; renderSettings();
    try {
      if (act === "save") {
        const saved = await api("/api/settings/connections", { body: payload() });
        window.dispatchEvent(new Event("tsh:connections"));
        S.form.editing = true; S.form.secretsSet = saved.connection.secrets_set || [];
        Object.keys(S.form.values).forEach((k) => { if (S.form.secretsSet.includes(k)) S.form.values[k] = MASKED; });
        S.result = await api(`/api/settings/connections/${encodeURIComponent(S.form.name)}/test`, { body: {} });
        S.status[S.form.name] = S.result;
        toast(`Saved “${S.form.name}”${S.result.ok ? " and connected" : ""}. The agent can use it now.`, 4000);
        if (S.result.ok) { S.busy = false; return openBrowse(S.form.name); }
      } else {
        S.result = await api("/api/settings/connections/test", { body: payload() });
      }
    } catch (e) { S.result = { ok: false, error: e.message }; }
    S.busy = false; return renderSettings();
  }
  if (act === "validate") {
    if (!S.mapping.time_col || !S.mapping.target_col) return toast("Choose the date and target columns first");
    S.busy = "Validating the full table…"; renderSettings();
    S.validation = await api(`/api/settings/connections/${encodeURIComponent(S.preview.name)}/validate`,
      { body: { object: S.preview.object, mapping: { ...S.mapping, freq: S.mapping.freq || null } } }).catch((e) => ({ ok: false, error: e.message }));
    S.busy = false; return renderSettings();
  }
  if (act === "load") {
    S.busy = "Loading the dataset…"; renderSettings();
    const M = S.mapping;
    try {
      const r = await api("/api/tools/load_dataset", { body: { source: `connector:${S.preview.name}`, object: S.preview.object, id_cols: M.id_cols.length ? M.id_cols : null,
        time_col: M.time_col, target_col: M.target_col, exog: M.exog, freq: M.freq || null, description: `${S.preview.object} from ${S.preview.name}` }, timeout: 300000 });
      if (r.is_error) throw new Error(r.summary?.error || "load failed");
      toast(`Loaded ${fmt(r.summary.series)} series as ${r.summary.handle}: ask the agent to plan on it.`, 5000);
    } catch (e) { toast(e.message, 6000); }
    S.busy = false; return renderSettings();
  }
  if (act === "attach" || act === "plan") {
    const a = { type: "connection", connection: S.preview.name, object: S.preview.object, mappingText: mappingText(), mappingArgs: mappingArgs() };
    if (act === "attach") {
      UI.attachments = UI.attachments.filter((x) => !(x.type === "connection" && x.connection === a.connection && x.object === a.object)).concat([a]);
      renderAttachments(); closeSettings(); $("#input").focus();
      return toast("Attached: now ask your question about this data");
    }
    if (UI.busy) return toast("The agent is still working on the last question");
    closeSettings();
    UI.attachments = UI.attachments.concat([a]); renderAttachments();
    return send(`Plan on ${S.preview.object} from ${S.preview.name}: load it, check and fix data quality, forecast it, and summarize what you found.`);
  }
}

// ============================================================================================ plugins
function pluginsHtml() {
  const P = S.plugins;
  if (!P) return `<div class="testing"><span class="spin"></span> Loading plugins…</div>`;
  const by = {};
  P.plugins.forEach((p) => (by[p.bundle] = by[p.bundle] || []).push(p));
  const conf = S.confirm;
  return `<div class="dsec-h"><h3>Plugins</h3><span class="muted small">Everything in the harness is a plugin: data sources, models, tools, agents. Switch them and change their settings here.</span></div>
    ${P.restart_required ? `<div class="banner warn">↻ <div style="flex:1"><b>Restart to apply.</b> Plugins wire their services together at start-up, so switches and settings take effect after a restart.</div><button class="primary" data-restart>Restart now</button></div>` : ""}
    ${conf ? `<div class="banner note">ⓘ <div style="flex:1">Turning off <b>${esc(conf.ids.join(", "))}</b> also turns off <b>${esc(conf.also.join(", "))}</b>, which ${conf.also.length === 1 ? "needs" : "need"} it.</div>
      <button data-pc="0">Cancel</button><button class="primary" data-pc="1">Turn off all</button></div>` : ""}
    ${Object.entries(by).map(([bundle, list]) => `<div class="pgroup"><div class="lbl" style="margin:8px 0 6px">${esc(bundle)}</div><div class="plist">
      ${list.map((p) => `<div class="prow"><button class="switch ${p.enabled ? "on" : ""}" data-pl="${esc(p.id)}" ${p.locked ? "disabled title='Core plugin: always on'" : ""} aria-label="toggle ${esc(p.id)}"></button>
        <div style="min-width:0"><div class="pn">${esc(p.id)} ${p.failed ? `<span title="${esc(p.failed)}">${badge("error", "failed")}</span>` : p.pending ? badge("warning", p.enabled ? "on after restart" : "off after restart")
          : p.running ? badge("ok", "running") : badge("neutral", "off")}${p.locked ? ' <span class="tag">core</span>' : ""}${p.config_pending ? ' <span class="tag on">settings changed</span>' : ""}</div>
          <div class="pdsc">${esc(p.description || "")}</div>
          ${p.provides.length || p.tools.length ? `<div class="pprov">${p.provides.map((x) => `<span class="tag">provides ${esc(x)}</span>`).join("")}
            ${p.tools.length ? `<details><summary>${p.tools.length} tool${p.tools.length === 1 ? "" : "s"}</summary><div class="small mono muted">${esc(p.tools.join(", "))}</div></details>` : ""}</div>` : ""}</div>
        <div>${p.configurable || p.managed_in ? `<button class="sm" data-pconf="${esc(p.id)}" ${p.managed_in && !p.configurable ? `data-goto="${esc(p.managed_in)}"` : ""}>Settings</button>` : ""}</div></div>`).join("")}</div></div>`).join("")}`;
}
function bindPlugins() {
  $$("[data-pconf]").forEach((el) => el.addEventListener("click", () => (el.dataset.goto ? openSettings(el.dataset.goto) : PluginConfig.open(el.dataset.pconf))));
  $$("[data-restart]").forEach((el) => el.addEventListener("click", () => window.restartServer()));
  $$("[data-pl]").forEach((el) => el.addEventListener("click", async () => {
    const id = el.dataset.pl, p = S.plugins.plugins.find((x) => x.id === id), on = !p.enabled;
    const changes = { [id]: on };
    if (!on) {
      const dry = await api("/api/settings/plugins", { body: { enabled: changes, dry_run: true } }).catch((e) => (toast(e.message, 5000), null));
      if (!dry) return;
      if (dry.also_disabled.length) { S.confirm = { ids: [id], also: dry.also_disabled, changes }; return renderSettings(); }
    }
    await applyPlugins(changes);
  }));
  $$("[data-pc]").forEach((el) => el.addEventListener("click", async () => {
    const c = S.confirm; S.confirm = null;
    if (el.dataset.pc === "1") await applyPlugins(c.changes); else renderSettings();
  }));
}
async function applyPlugins(changes) {
  try { S.plugins = await api("/api/settings/plugins", { body: { enabled: changes } }); toast("Saved: restart the server to apply"); } catch (e) { toast(e.message, 5000); }
  renderSettings();
}

// ============================================================================================ boot
document.addEventListener("DOMContentLoaded", () => {
  $("#open-settings").addEventListener("click", () => openSettings("connections"));
  $("#open-jobs")?.addEventListener("click", () => openSettings("schedules"));
  $("#open-models")?.addEventListener("click", () => openSettings("models"));
  $("#close-settings").addEventListener("click", closeSettings);
  $("#scrim").addEventListener("click", closeSettings);
  document.addEventListener("keydown", (e) => { if (e.key === "Escape" && $("#drawer").classList.contains("open")) closeSettings(); });
  $$("#dtabs .tab").forEach((t) => t.addEventListener("click", () => {
    S.tab = t.dataset.tab; window.PluginConfig?.close(); if (S.tab === "models") window.Models.reset();
    $$("#dtabs .tab").forEach((x) => x.classList.toggle("on", x === t)); refreshSettings();
  }));
});
