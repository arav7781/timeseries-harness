/* Plugin settings: every plugin's Config model becomes a form (switches, numbers, choices, lists, JSON for nested
   settings). Saved values are patch rows in .tsh/settings.yaml, applied at the next start ("Restart now" does it). */
"use strict";

const PC = { id: null, data: null, draft: {}, errors: null, busy: false };
const SECRETISH = /(^|_)(api_?key|secret|token|password|passwd|private_key|access_key|client_secret)$/i;

function pcResolve(schema, prop) {
  let s = prop, nullable = false;
  if (s.$ref) s = schema.$defs?.[s.$ref.split("/").pop()] || s;
  if (s.allOf && s.allOf.length === 1) s = { ...s, ...pcResolve(schema, s.allOf[0]) };
  if (s.anyOf) {
    const opts = s.anyOf.filter((x) => x.type !== "null");
    nullable = opts.length < s.anyOf.length;
    if (opts.length === 1) s = { ...s, ...pcResolve(schema, opts[0]).s, anyOf: undefined };
  }
  return { s, nullable };
}
function pcKind(s, key) {
  if (s.enum) return "enum";
  if (s.type === "boolean") return "bool";
  if (s.type === "integer" || s.type === "number") return "num";
  if (s.type === "string") return SECRETISH.test(key) ? "secret" : "text";
  if (s.type === "array" && s.items && ["string", "number", "integer"].includes(s.items.type) && !s.items.enum) return "list";
  if (s.type === "array" && s.items && s.items.enum) return "multi";
  return "json";
}
const pcTitle = (k, s) => {
  const t = s.title && s.title.toLowerCase() !== k.replace(/_/g, " ") ? s.title.replace(/([a-z])([A-Z])/g, "$1 $2") : k.replace(/_/g, " ");
  return t.charAt(0).toUpperCase() + t.slice(1).toLowerCase();
};

async function pcOpen(id) {
  PC.id = id; PC.data = null; PC.draft = {}; PC.errors = null; renderSettings();
  try { PC.data = await api(`/api/settings/plugins/${encodeURIComponent(id)}/config`); } catch (e) { toast(e.message, 5000); PC.id = null; }
  renderSettings();
}
function pcHtml() {
  const D = PC.data;
  const head = `<div class="crumbs"><a data-pca="back">← Plugins</a> / <b>${esc(PC.id)}</b></div>`;
  if (!D) return head + `<div class="testing"><span class="spin"></span> Loading settings…</div>`;
  if (!D.schema) return head + `<div class="empty">This plugin has no settings.</div>`;
  const props = D.schema.properties || {};
  const goto = D.managed_in ? `<div class="banner note">ⓘ <div style="flex:1">This plugin has its own page with forms and tests.</div><button data-pca="goto">Open ${esc(D.managed_in)}</button></div>` : "";
  return `${head}<div class="dsec-h"><h3>${esc(PC.id)}</h3><span class="muted small">${esc(D.description || "")}</span></div>
    ${goto}
    ${D.pending ? `<div class="banner warn">↻ <div style="flex:1"><b>Saved, not applied yet.</b> Restart to load the plugin with these settings.</div><button class="primary" data-pca="restart">Restart now</button></div>` : ""}
    <div class="form"><div class="fgrid">${Object.entries(props).map(([k, p]) => pcFieldHtml([k], p)).join("")}</div>
      ${PC.errors ? `<div class="result bad"><div class="rh">✕ Not saved</div><div class="err">${esc(PC.errors)}</div></div>` : ""}
      <div class="fh" style="margin-top:12px">Saved to <span class="mono">.tsh/settings.yaml</span> as a patch row (same as a <span class="mono">patch:</span> entry in tsh.yaml). Secret-looking fields go to <span class="mono">.tsh/secrets.env</span>.</div>
      <div class="factions"><span class="spacer"></span><button data-pca="back">Cancel</button>
        <button class="primary" data-pca="save" ${PC.busy || !Object.keys(PC.draft).length ? "disabled" : ""}>Save settings</button></div></div>`;
}
const getAt = (obj, path) => path.reduce((o, k) => (o == null ? undefined : o[k]), obj);
function pcValue(path) {
  const top = path[0];
  return getAt(top in PC.draft ? PC.draft : PC.data.values, path);
}
function pcSet(path, v) {
  const top = path[0];
  if (path.length === 1) { PC.draft[top] = v; return; }
  const obj = JSON.parse(JSON.stringify((top in PC.draft ? PC.draft[top] : PC.data.values[top]) ?? {}));
  let o = obj;
  for (const k of path.slice(1, -1)) { o[k] = o[k] ?? {}; o = o[k]; }
  o[path[path.length - 1]] = v;
  PC.draft[top] = obj;
}

function pcFieldHtml(path, prop) {
  const D = PC.data, k = path[path.length - 1], key = path.join(".");
  let { s } = pcResolve(D.schema, prop);
  if (s.items && s.items.$ref) s = { ...s, items: pcResolve(D.schema, s.items).s };
  const top = path.length === 1;
  const over = top && (D.overrides.includes(k) || k in PC.draft);
  const flag = over ? `<span class="tag on" title="Set here, overrides the profile">set here</span> <a class="pcreset" data-pcreset="${esc(k)}" title="Back to the profile value">reset</a>` : "";
  const help = s.description || prop.description || "";
  if (s.properties && pcKind(s, k) === "json") { // a nested settings group: its own sub-form
    return `<fieldset class="pcgroup"><legend>${esc(pcTitle(k, s))} ${flag}</legend>${help ? `<div class="fh">${esc(help)}</div>` : ""}
      <div class="fgrid">${Object.entries(s.properties).map(([ck, cp]) => pcFieldHtml([...path, ck], cp)).join("")}</div></fieldset>`;
  }
  const kind = pcKind(s, k);
  let v = pcValue(path);
  if (v === undefined) v = s.default ?? (s.type === "object" ? {} : s.type === "array" ? [] : undefined);
  const id = `pc_${key.replace(/\W/g, "_")}`, attrs = `data-pck="${esc(key)}" data-kind="${kind}"`;
  let input;
  if (kind === "bool") input = `<button class="switch ${v ? "on" : ""}" ${attrs} aria-label="${esc(k)}"></button>`;
  else if (kind === "enum") input = `<select class="in" id="${id}" ${attrs}>${s.enum.map((o) => `<option ${o === v ? "selected" : ""}>${esc(o)}</option>`).join("")}</select>`;
  else if (kind === "num") input = `<input class="in" id="${id}" type="number" step="any" ${attrs} value="${esc(v ?? "")}">`;
  else if (kind === "text" || kind === "secret") input = `<input class="in" id="${id}" type="${kind === "secret" ? "password" : "text"}" ${attrs} value="${esc(kind === "secret" && v === MASKED ? "" : v ?? "")}" placeholder="${esc(kind === "secret" && v ? "saved, leave blank to keep (or ${env:VAR})" : "")}" spellcheck="false" autocomplete="off">`;
  else if (kind === "list") input = `<input class="in" id="${id}" ${attrs} data-item="${esc(s.items.type)}" value="${esc((v || []).join(", "))}" placeholder="comma separated">`;
  else if (kind === "multi") input = `<div class="multi">${s.items.enum.map((o) => `<button ${attrs} data-opt="${esc(o)}" class="${(v || []).includes(o) ? "on" : ""}">${esc(o)}</button>`).join("")}</div>`;
  else input = `<textarea class="in mono pcjson" id="${id}" ${attrs} rows="${Math.min(14, Math.max(3, JSON.stringify(v ?? null, null, 2).split("\n").length))}" spellcheck="false">${esc(JSON.stringify(v ?? null, null, 2))}</textarea>`;
  return `<div class="field ${["json", "multi", "list"].includes(kind) ? "wide" : ""}"><label for="${id}">${esc(pcTitle(k, s))} ${flag}</label>
    ${input}${help ? `<div class="fh">${esc(help)}</div>` : ""}</div>`;
}
function pcReadOne(el) {
  const path = el.dataset.pck.split("."), kind = el.dataset.kind;
  let v = el.value;
  if (kind === "num") v = v === "" ? null : Number(v);
  else if (kind === "list") v = v.split(",").map((x) => x.trim()).filter(Boolean).map((x) => (el.dataset.item === "string" ? x : Number(x)));
  else if (kind === "json") { try { v = JSON.parse(v); } catch { PC.errors = `${el.dataset.pck}: not valid JSON`; return; } }
  else if (kind === "secret" && v === "") return; // keep the saved secret
  PC.errors = null;
  if (JSON.stringify(v) !== JSON.stringify(pcValue(path))) pcSet(path, v);
}
function pcBind() {
  const body = $("#dbody");
  $$("[data-pca]", body).forEach((el) => el.addEventListener("click", (e) => { e.preventDefault(); pcAction(el.dataset.pca); }));
  $$("[data-pck]", body).forEach((el) => {
    const path = el.dataset.pck.split("."), kind = el.dataset.kind;
    if (kind === "bool") el.addEventListener("click", () => { pcSet(path, !pcValue(path)); renderSettings(); });
    else if (kind === "multi") el.addEventListener("click", () => { const cur = [...(pcValue(path) || [])], o = el.dataset.opt; pcSet(path, cur.includes(o) ? cur.filter((x) => x !== o) : [...cur, o]); renderSettings(); });
    else el.addEventListener("change", () => { pcReadOne(el); renderSettings(); });
  });
  $$("[data-pcreset]", body).forEach((el) => el.addEventListener("click", (e) => { e.preventDefault(); PC.draft[el.dataset.pcreset] = null; renderSettings(); }));
}

async function pcAction(act) {
  if (act === "back") { PC.id = null; return refreshSettings(); }
  if (act === "goto") { const t = PC.data.managed_in; PC.id = null; return openSettings(t); }
  if (act === "restart") return restartServer();
  if (act === "save") {
    if (PC.errors) return renderSettings();
    PC.busy = true; renderSettings();
    try {
      await api(`/api/settings/plugins/${encodeURIComponent(PC.id)}/config`, { body: { values: PC.draft } });
      toast("Saved: restart to apply", 3500);
      PC.draft = {}; PC.data = await api(`/api/settings/plugins/${encodeURIComponent(PC.id)}/config`);
    } catch (e) { PC.errors = e.message; }
    PC.busy = false; return renderSettings();
  }
}

/* Restart `tsh serve` in place, wait for it, then reload the page. */
async function restartServer() {
  if (!confirm("Restart the harness server now? Running jobs and open answers are interrupted.")) return;
  try { await api("/api/settings/restart", { body: {}, headers: { "X-TSH-Action": "restart" } }); } catch (e) { return toast(e.message, 5000); }
  toast("Restarting…", 20000);
  const t0 = Date.now();
  await new Promise((r) => setTimeout(r, 1500));
  while (Date.now() - t0 < 90000) {
    try { const r = await fetch("/api/settings/plugins", { cache: "no-store" }); if (r.ok) return location.reload(); } catch { /* not up yet */ }
    await new Promise((r) => setTimeout(r, 1000));
  }
  toast("The server did not come back: start `tsh serve` again in the terminal.", 8000);
}
window.PluginConfig = { open: pcOpen, html: pcHtml, bind: pcBind, active: () => !!PC.id, close: () => { PC.id = null; } };
window.restartServer = restartServer;
