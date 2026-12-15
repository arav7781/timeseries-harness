/* Models tab: add any model provider (Claude, OpenAI, Azure OpenAI, Gemini, Vertex AI, OpenRouter, Groq, Ollama…), test
   it, and choose which model serves each task. A saved model works at once (no restart); keys go to .tsh/secrets.env.
   The same store is behind `tsh llm …` and the llm.* rows in tsh.yaml. */
"use strict";

const M = { view: "list", cat: null, groups: [], data: null, error: null, form: null, result: null, busy: false, tests: {}, fetched: null };

const llmProv = (id) => (M.cat || []).find((p) => p.id === id) || { id, label: id === "scripted" ? "Scripted (offline demo)" : id, color: "#8a8a8a", mark: id.slice(0, 2), fields: [], driver: { installed: true }, summary: "" };
function llmMark(p) {
  const key = p.brand || p.id, has = (window.BRAND_MARKS || {})[key];
  const inner = has ? brandMark(key) : `<span class="mmk" style="color:${esc(p.color)}">${esc(p.mark || p.id.slice(0, 2))}</span>`;
  return `<div class="plogo" style="--bc:${esc(p.color)}" title="${esc(p.label || "")}">${inner}</div>`;
}
const refOf = (m) => `${m.name}:${m.model}`;

async function modelsRefresh() {
  M.error = null;
  try {
    if (!M.cat) { const c = await api("/api/settings/llm/providers", { timeout: 20000 }); M.cat = c.providers; M.groups = c.groups; }
    if (M.view === "list") M.data = await api("/api/settings/llm", { timeout: 20000 });
  } catch (e) {
    M.error = e.status === 404
      ? "This server is running an older version without the Models API. Restart tsh serve (Ctrl+C, then run it again) and press Retry."
      : e.message;
  }
}
function modelsRender() {
  const body = $("#dbody");
  body.innerHTML = M.view === "pick" ? mPickHtml() : M.view === "form" ? mFormHtml() : mListHtml();
  mBind();
}
window.Models = { refresh: modelsRefresh, render: modelsRender, reset: () => { M.view = "list"; M.cat = null; } };

// ============================================================================================ list + routing
function statusBadge(m) {
  const t = M.tests[m.name];
  if (t && t.ok === null) return `<span class="spin sm"></span>`;
  if (t) return t.ok ? `<span title="${esc(t.reply || "")}">${badge("ok", `ok · ${t.latency_ms} ms`)}</span>` : `<span title="${esc(t.error || "")}">${badge("error", "failed")}</span>`;
  if (!m.available) return `<span title="${esc(m.why || "")}">${badge("warning", m.why && m.why.startsWith("driver") ? "driver needed" : "no key")}</span>`;
  return badge("neutral", "ready");
}
function mListHtml() {
  const D = M.data;
  if (M.error) return `<div class="dsec-h"><h3>Models</h3></div><div class="result bad"><div class="rh">✕ Could not load the models</div>
    <div class="err">${esc(M.error)}</div><div class="factions"><span class="spacer"></span><button class="primary" data-ma="retry">Retry</button></div></div>`;
  if (!D) return `<div class="testing"><span class="spin"></span> Loading models…</div>`;
  const usable = D.models.filter((m) => m.available);
  const def = D.pins["*"];
  const cards = D.models.map((m) => {
    const p = llmProv(m.provider), t = M.tests[m.name];
    const isDef = def && def.split(":")[0] === m.name;
    return `<div class="ccard${isDef ? " mdef" : ""}"><div>${llmMark(p)}</div>
      <div style="min-width:0"><div class="cn">${esc(m.name)} <span class="tag">${esc(m.label || p.label)}</span> <span class="tag">${m.source === "ui" ? "added here" : "tsh.yaml"}</span>
        ${statusBadge(m)}${isDef ? ` <span class="tag on">default for every task</span>` : ""}</div>
        <div class="cw" title="${esc(m.model)} @ ${esc(m.host)}">${esc(m.model || "")} <span class="muted">· ${esc(m.host || m.protocol)}</span></div>
        ${t && t.ok === false ? `<div class="mfail">${esc(t.hint || t.error || "")}</div>` : ""}
        ${t && t.ok ? `<div class="mok">“${esc((t.reply || "").slice(0, 110))}”${t.tokens_per_s ? ` · ${t.tokens_per_s} tok/s` : ""}${t.first_token_ms ? ` · first token ${t.first_token_ms} ms` : ""}</div>` : ""}</div>
      <div class="ca"><button data-ma="test" data-n="${esc(m.name)}">Test</button>
        ${m.available && !isDef ? `<button data-ma="default" data-n="${esc(m.name)}" title="Use this model for every task">Use</button>` : ""}
        ${m.source === "ui" ? `<button data-ma="edit" data-n="${esc(m.name)}">Edit</button><button class="danger" data-ma="remove" data-n="${esc(m.name)}" title="Remove this model">✕</button>` : ""}</div></div>`;
  }).join("");
  const opt = (sel, auto) => `<option value="">${esc(auto)}</option>` + usable.map((m) => `<option value="${esc(refOf(m))}" ${sel === refOf(m) ? "selected" : ""}>${esc(m.name)} · ${esc(m.model)}</option>`).join("")
    + (sel && !usable.some((m) => refOf(m) === sel) ? `<option value="${esc(sel)}" selected>${esc(sel)}</option>` : "");
  const TASK_HELP = { default: "Chat and anything without a task class", reasoning: "Planning, diagnosis, multi-step tool use", extract: "Reading documents, pulling fields", narrate: "Summaries and write-ups" };
  const rows = D.tasks.map((t) => `<tr><td><b>${esc(t.task)}</b><div class="muted small">${esc(TASK_HELP[t.task] || "")}</div></td>
      <td class="mono small">${t.resolved ? esc(t.resolved) : `<span class="warnc">none available</span>`}</td>
      <td><select class="in" data-pin="${esc(t.task)}">${opt(D.ui_pins[t.task] || "", t.chain.length ? `Automatic: ${t.chain.join(" → ")}` : "Automatic")}</select></td></tr>`).join("");
  return `<div class="dsec"><div class="dsec-h"><h3>Models</h3><span class="spacer"></span><button class="primary" data-ma="add">＋ Add model</button></div>
    <p class="muted small" style="margin:0 0 12px">Bring any model: Anthropic, OpenAI, Azure, Google, a router like OpenRouter, fast inference like Groq, or your own servers.
      Saved models work right away. Keys stay on this machine (<span class="mono">.tsh/secrets.env</span>) and are never shown again.</p>
    ${!usable.length ? `<div class="banner warn">▲ <div><b>No model is ready.</b> Add one below, or set a key for a model from tsh.yaml. Until then the agent cannot answer.</div></div>` : ""}
    <div class="mdefault"><div><div class="lbl">Default model</div><div class="muted small">Used for every task unless a task below picks its own.</div></div>
      <select class="in" data-pin="*">${opt(def || "", "Automatic (the order in tsh.yaml)")}</select></div>
    ${cards || `<div class="empty">No models yet.</div>`}
    <div class="sub-h" style="margin-top:18px">Routing: which model does what</div>
    <table class="rtable"><thead><tr><th>Task</th><th>Uses now</th><th>Model</th></tr></thead><tbody>${rows}</tbody></table>
    <p class="muted small" style="margin-top:8px">Agents ask for a task class (<span class="mono">model: task:reasoning</span>). Pick a fast, cheap model for extraction and a strong one for reasoning.
      The same choices: <span class="mono">tsh llm pin reasoning claude</span>.</p></div>`;
}

// ============================================================================================ pick
function mPickHtml() {
  return `<div class="crumbs"><a data-ma="home">← Models</a></div><div class="dsec-h"><h3>Choose a model provider</h3></div>
    ${M.groups.map((g) => `<div class="pgroup"><div class="lbl" style="margin:6px 0">${esc(g)}</div><div class="pgrid">
      ${M.cat.filter((p) => p.group === g).map((p, i) => `<button class="ptile" data-mpick="${esc(p.id)}" style="animation:float-in .5s var(--ease) ${i * 0.03}s both">${llmMark(p)}
        <div><div class="pt">${esc(p.label)}</div><div class="ps">${esc(p.summary)}</div>
        <div class="pdrv">${p.driver.installed ? badge("ok", "ready") : `<span title="${esc(p.driver.install)}">${badge("warning", "driver needed")}</span>`}</div></div></button>`).join("")}
    </div></div>`).join("")}
    <p class="muted small">Not listed? Anything that speaks the OpenAI chat API works through <b>Any OpenAI-compatible API</b>; a plugin can add a tile with <span class="mono">register_llm_provider()</span>.</p>`;
}

// ============================================================================================ form
function mNewForm(pid, existing) {
  const p = llmProv(pid), values = {};
  p.fields.forEach((f) => { if (f.default !== undefined) values[f.key] = f.default; });
  if (existing) Object.assign(values, existing.values || {});
  let name = existing ? existing.name : ({ anthropic: "claude", openai: "openai", google_gemini: "gemini", azure_openai: "azure", vertex_ai: "vertex", databricks_serving: "databricks_llm", custom: "my_model" }[pid] || pid);
  const taken = new Set((M.data?.models || []).map((m) => m.name));
  if (!existing) { const b = name; let i = 2; while (taken.has(name)) name = `${b}_${i++}`; }
  M.form = { provider: pid, name, editing: !!existing, values, secretsSet: existing?.secrets_set || [], advanced: false, errors: {}, makeDefault: !existing && !(M.data?.models || []).some((m) => m.available) };
  M.result = null; M.fetched = null; M.view = "form";
}
function mFieldHtml(f, F) {
  if (f.type !== "model") return fieldHtml(f, F);
  const v = F.values[f.key] ?? "", bad = F.errors[f.key] ? " bad" : "";
  const list = [...new Set([...(M.fetched || []), ...(f.suggest || [])])];
  return `<div class="field wide"><label for="f_model">${esc(f.label)} <span class="req">*</span></label>
    <div class="paste"><input class="in${bad}" id="f_model" data-k="model" list="model-list" value="${esc(v)}" placeholder="${esc(f.placeholder || "")}" spellcheck="false" autocomplete="off">
      <button data-ma="fetch" ${M.busy ? "disabled" : ""}>Fetch models</button></div>
    <datalist id="model-list">${list.map((x) => `<option value="${esc(x)}">`).join("")}</datalist>
    ${M.fetched ? `<div class="fh">${M.fetched.length} models found on the endpoint; start typing to filter.</div>` : f.help ? `<div class="fh">${esc(f.help)}</div>` : ""}</div>`;
}
function mFormHtml() {
  const F = M.form, p = llmProv(F.provider), r = M.result;
  const fields = activeFields(p, F.values), basic = fields.filter((f) => !f.advanced), adv = fields.filter((f) => f.advanced);
  return `<div class="crumbs"><a data-ma="${F.editing ? "home" : "add"}">← ${F.editing ? "Models" : "Providers"}</a></div>
    <div class="dsec-h">${llmMark(p)}<div><h3>${esc(p.label)}</h3><div class="muted small">${esc(p.summary)}${p.keys_url ? ` <a href="${esc(p.keys_url)}" target="_blank" rel="noopener">Get a key ↗</a>` : ""}</div></div></div>
    ${p.driver.installed ? "" : `<div class="banner warn">▲ <div><b>Driver not installed</b> (${esc(p.driver.missing.join(", "))}). Install it, then restart the server:
      <div class="mono" style="margin-top:3px">${esc(p.driver.install)}</div>Run it in the project folder, then press Check again (no restart needed).</div>
      <button data-ma="recheck">Check again</button></div>`}
    <div class="form"><div class="fgrid">
        <div class="field wide"><label for="f__name">Name <span class="req">*</span></label>
          <input class="in${F.errors._name ? " bad" : ""}" id="f__name" value="${esc(F.name)}" ${F.editing ? "readonly" : ""} spellcheck="false">
          <div class="fh">How routing and agents refer to it (<span class="mono">${esc(F.name || "claude")}</span> or <span class="mono">${esc(F.name || "claude")}:&lt;model&gt;</span>). Lowercase, digits and _.</div></div>
        ${basic.map((f) => mFieldHtml(f, F)).join("")}
        ${F.advanced ? adv.map((f) => mFieldHtml(f, F)).join("") : ""}
      </div>
      ${adv.length ? `<a class="adv-toggle" data-ma="adv">${F.advanced ? "▾ Hide advanced" : "▸ Advanced settings"}</a>` : ""}
      <label class="chk"><input type="checkbox" id="f__default" ${F.makeDefault ? "checked" : ""}> Use this model for every task</label>
      ${M.busy ? `<div class="testing"><span class="spin"></span> ${esc(M.busy)} <div class="scanbar"></div></div>` : ""}
      ${r ? mResultHtml(r) : ""}
      <div class="fh" style="margin-top:12px">🔒 Keys are stored in <span class="mono">.tsh/secrets.env</span> (not in tsh.yaml) and never returned to the browser or sent to other models.</div>
      <div class="factions"><span class="spacer"></span>
        <button data-ma="test-draft" ${M.busy ? "disabled" : ""}>Test</button>
        <button class="primary" data-ma="save" ${M.busy ? "disabled" : ""}>${F.editing ? "Save changes" : "Save model"}</button></div></div>`;
}
function mResultHtml(r) {
  if (r.ok) return `<div class="result ok"><div class="rh">✓ ${esc(r.model || "")} answered in ${r.latency_ms} ms${r.tokens_per_s ? ` · ${r.tokens_per_s} tokens/s` : ""}</div>
    <div class="small">“${esc(r.reply || "")}”</div>${r.models && r.models.length ? `<div class="small muted" style="margin-top:3px">${r.models.length} models available on this endpoint.</div>` : ""}</div>`;
  return `<div class="result bad"><div class="rh">✕ ${r.code === "MISSING_DRIVER" ? "Driver needed" : "Could not use this model"}</div>${r.hint ? `<div class="small" style="margin-top:3px">${esc(r.hint)}</div>` : ""}<div class="err">${esc(r.error || "")}</div></div>`;
}
function mReadForm() {
  const F = M.form, p = llmProv(F.provider);
  const n = $("#f__name"); if (n) F.name = n.value.trim();
  const d = $("#f__default"); if (d) F.makeDefault = d.checked;
  $$("#dbody [data-k]").forEach((el) => {
    const f = p.fields.find((x) => x.key === el.dataset.k);
    let v = el.value;
    if (f && f.type === "number" && v !== "") v = Number(v);
    if (f && f.secret && v === "" && F.secretsSet.includes(f.key)) v = MASKED;
    F.values[el.dataset.k] = v;
  });
}
function mCheck() {
  const F = M.form, p = llmProv(F.provider), errs = {};
  if (!/^[a-z](?!.*__)[a-z0-9_]{1,39}$/.test(F.name)) errs._name = true;
  activeFields(p, F.values).forEach((f) => {
    const v = F.values[f.key];
    if (f.required && (v === undefined || v === null || String(v).trim() === "") && !(f.secret && F.secretsSet.includes(f.key))) errs[f.key] = true;
  });
  F.errors = errs;
  return !Object.keys(errs).length;
}
function mPayload() {
  const F = M.form, vals = {};
  activeFields(llmProv(F.provider), F.values).forEach((f) => { const v = F.values[f.key]; if (v !== undefined && v !== "") vals[f.key] = v; });
  return { name: F.name, provider: F.provider, values: vals, create: !F.editing, make_default: F.makeDefault };
}

// ============================================================================================ events
function mBind() {
  const body = $("#dbody");
  $$("[data-ma]", body).forEach((el) => el.addEventListener("click", (e) => { e.preventDefault(); mAction(el.dataset.ma, el.dataset.n); }));
  $$("[data-mpick]", body).forEach((el) => el.addEventListener("click", () => { mNewForm(el.dataset.mpick); modelsRender(); }));
  $$("[data-pin]", body).forEach((el) => el.addEventListener("change", () => mPin({ [el.dataset.pin]: el.value || null })));
  const auth = $('#dbody select[data-k="auth"]');
  if (auth) auth.addEventListener("change", () => { mReadForm(); M.result = null; modelsRender(); });
}
async function mPin(changes) {
  try {
    const r = await api("/api/settings/llm/pins", { body: { pins: changes } });
    Object.assign(M.data, r);
    const k = Object.keys(changes)[0], v = changes[k];
    toast(v ? `${k === "*" ? "Every task" : k} now uses ${v}` : `${k === "*" ? "Default" : k}: automatic`);
  } catch (e) { toast(e.message, 5000); }
  modelsRender();
}
async function mAction(act, name) {
  if (act === "home") { M.view = "list"; await modelsRefresh(); return modelsRender(); }
  if (act === "retry" || act === "recheck") {
    M.cat = null; M.data = null; M.error = null; modelsRender();
    const pid = M.form?.provider; await modelsRefresh();
    if (act === "recheck" && M.view === "form" && pid) { const p = llmProv(pid); toast(p.driver.installed ? "Driver found: ready to use" : "Still not installed", 3000); }
    return modelsRender();
  }
  if (act === "add") { M.view = "pick"; return modelsRender(); }
  if (act === "adv") { mReadForm(); M.form.advanced = !M.form.advanced; return modelsRender(); }
  if (act === "edit") { const m = M.data.models.find((x) => x.name === name); mNewForm(m.provider, m); return modelsRender(); }
  if (act === "default") { const m = M.data.models.find((x) => x.name === name); return mPin({ "*": refOf(m) }); }
  if (act === "remove") {
    if (!confirm(`Remove the model “${name}” and its saved key?`)) return;
    try { await api(`/api/settings/llm/${encodeURIComponent(name)}`, { method: "DELETE" }); toast(`Removed ${name}`); } catch (e) { toast(e.message, 5000); }
    await modelsRefresh(); return modelsRender();
  }
  if (act === "test") {
    M.tests[name] = { ok: null }; modelsRender();
    M.tests[name] = await api(`/api/settings/llm/${encodeURIComponent(name)}/test`, { body: {}, timeout: 90000 }).catch((e) => ({ ok: false, error: e.message }));
    return modelsRender();
  }
  if (act === "fetch") {
    mReadForm(); M.busy = "Asking the endpoint for its models…"; modelsRender();
    const r = await api("/api/settings/llm/fetch-models", { body: mPayload(), timeout: 60000 }).catch((e) => ({ ok: false, error: e.message }));
    M.busy = false;
    if (r.ok) { M.fetched = r.models; toast(`${r.models.length} models found`); } else { M.result = r; }
    return modelsRender();
  }
  if (act === "test-draft" || act === "save") {
    mReadForm();
    if (!mCheck()) { modelsRender(); return toast("Fill in the highlighted fields"); }
    M.busy = act === "save" ? "Saving and testing…" : "Sending a test prompt…"; M.result = null; modelsRender();
    try {
      if (act === "save") {
        const r = await api("/api/settings/llm", { body: mPayload() });
        M.form.editing = true; M.form.secretsSet = r.model.secrets_set || [];
        Object.keys(M.form.values).forEach((k) => { if (M.form.secretsSet.includes(k)) M.form.values[k] = MASKED; });
        M.result = await api(`/api/settings/llm/${encodeURIComponent(M.form.name)}/test`, { body: {}, timeout: 90000 });
        M.tests[M.form.name] = M.result;
        toast(`Saved “${M.form.name}”${M.result.ok ? ": it answers" : ""}. ${M.form.makeDefault ? "Every task uses it now." : "Pick it in Routing to use it."}`, 4500);
        if (M.result.ok) { M.busy = false; M.view = "list"; await modelsRefresh(); return modelsRender(); }
      } else {
        M.result = await api("/api/settings/llm/test", { body: mPayload(), timeout: 90000 });
        if (M.result.models && M.result.models.length) M.fetched = M.result.models;
      }
    } catch (e) { M.result = { ok: false, error: e.message }; }
    M.busy = false; return modelsRender();
  }
}
