/* Deploy tab of the Data & plugins drawer: run the harness on your own cluster.
   Kubernetes: pick a context from your kubeconfig, set namespace / image / size / storage / credentials, check the
   cluster (each check is a real kubectl or helm call), review the values.yaml and the exact helm command, confirm,
   then follow the install live: helm, the pod coming up, and a health check through the cluster.
   Docker: the build and run commands for one container. Everything goes through /api/deploy. */
"use strict";

const D = { info: null, target: "k8s", form: null, checks: {}, checking: false, rendered: null, showValues: false, confirm: false,
  jobId: null, job: null, releases: null, uninstall: null, timer: null, view: "home" };
const CHECK_ICON = { ok: "✓", warn: "!", fail: "✕", wait: "" };

async function deployRefresh() {
  D.info = await api("/api/deploy", { timeout: 30000 });
  if (!D.form) D.form = { ...D.info.defaults };
  if (!D.form.context) D.form.context = D.info.contexts.current || D.info.contexts.contexts[0]?.name || "";
  await deployReleases();
}
async function deployReleases() {
  if (!D.info?.allowed || !D.form?.context) { D.releases = []; return; }
  try { D.releases = (await api(`/api/deploy/releases?context=${encodeURIComponent(D.form.context)}`, { timeout: 30000 })).releases; }
  catch { D.releases = []; }
}

// ---------------------------------------------------------------------------------------------------- home
function targetCard(id, mark, title, sub) {
  return `<button class="dp-target ${D.target === id ? "on" : ""}" data-d="target" data-id="${id}">
    <div class="plogo" style="--bc:${BRAND_MARKS[mark]?.color || "#475467"}">${brandMark(mark)}</div>
    <div><div class="pt">${title}</div><div class="ps">${sub}</div></div></button>`;
}
function deployHome() {
  const I = D.info;
  const head = `<div class="dsec"><div class="dsec-h"><h3>Run it on your cluster</h3><span class="spacer"></span>
      <span class="tag">chart ${esc(I.chart.name)} ${esc(I.chart.version)}</span></div>
    <p class="muted small" style="margin:0 0 12px">Install the harness inside your own network. One pod runs the agent, the API, the web UI and the scheduler;
      your data, model keys and plans stay in your cluster.</p>
    <div class="dp-targets">${targetCard("k8s", "kubernetes", "Kubernetes", "Helm chart · any cluster: EKS, AKS, GKE, OpenShift, on-prem")}
      ${targetCard("docker", "docker", "Docker", "One container on a VM or a workstation")}</div></div>`;
  if (!I.allowed) return head + `<div class="banner note">This harness runs inside a container. Install from the harness on your workstation.</div>`;
  return head + (D.target === "docker" ? dockerHtml() : releasesHtml() + k8sForm());
}

function releasesHtml() {
  if (!D.releases?.length) return "";
  const rows = D.releases.map((r) => `<div class="ccard dp-rel"><div class="plogo" style="--bc:${BRAND_MARKS.helm.color}">${brandMark("helm")}</div>
      <div style="min-width:0"><div class="cn">${esc(r.release)} <span class="tag">${esc(r.namespace)}</span>
        ${r.status === "deployed" ? badge("ok", r.ready && r.ready === r.pods ? `running ${r.ready}/${r.pods}` : `deployed ${r.ready}/${r.pods}`) : badge("warning", r.status)}</div>
        <div class="cw">${esc(r.context)} · revision ${esc(r.revision)} · ${esc(r.chart)} · updated ${esc(r.updated)}</div></div>
      <div class="ca"><button data-d="rel-edit" data-r="${esc(r.release)}" data-ns="${esc(r.namespace)}">Upgrade</button>
        <button class="danger" data-d="rel-rm" data-r="${esc(r.release)}" data-ns="${esc(r.namespace)}" title="helm uninstall">Uninstall</button></div></div>
      ${D.uninstall && D.uninstall.release === r.release && D.uninstall.namespace === r.namespace ? `<div class="dp-confirm bad">
        <div><b>Uninstall ${esc(r.release)}</b> from ${esc(r.namespace)} on ${esc(r.context)}? The pod and service go; the workspace volume (plans, artifacts, audit log) is kept.</div>
        <div class="factions"><button data-d="rm-cancel">Cancel</button><button class="danger" data-d="rm-go">Uninstall</button></div></div>` : ""}`).join("");
  return `<div class="dsec"><div class="dsec-h"><h3>Installed</h3>${badge("ok", `${D.releases.length} on ${esc(D.form.context)}`)}</div>${rows}</div>`;
}

function fld(id, label, value, hint = "", attrs = "") {
  return `<div class="field"><label for="dp_${id}">${label}</label><input class="in" id="dp_${id}" data-f="${id}" value="${esc(value ?? "")}" spellcheck="false" ${attrs}>
    ${hint ? `<div class="fh">${hint}</div>` : ""}</div>`;
}
function k8sForm() {
  const I = D.info, F = D.form, ctxs = I.contexts.contexts;
  const tools = I.tools, missing = ["kubectl", "helm"].filter((t) => !tools[t]?.found);
  const ctxSel = ctxs.length ? `<select class="in" id="dp_context" data-f="context">${ctxs.map((c) => `<option value="${esc(c.name)}" ${c.name === F.context ? "selected" : ""}>${esc(c.name)}${c.current ? "  · current" : ""}</option>`).join("")}</select>`
    : `<div class="empty small" style="padding:10px">No contexts in your kubeconfig. Add your cluster (e.g. <span class="mono">az aks get-credentials</span>, <span class="mono">aws eks update-kubeconfig</span>, <span class="mono">gcloud container clusters get-credentials</span>), then reopen this tab.</div>`;
  const sizes = Object.entries(I.sizes).map(([k, s]) => `<button class="${F.size === k ? "on" : ""}" data-d="size" data-id="${k}">${esc(s.label)} <span class="muted">${esc(s.detail)}</span></button>`).join("");
  return `${missing.length ? `<div class="banner warn">▲ <div><b>${esc(missing.join(" and "))} not found</b> on this machine. Install ${missing.length > 1 ? "them" : "it"} to check and install from here, or copy the values and command below.</div></div>` : ""}
  <div class="form dp-form">
    <div class="fgrid">
      <div class="field wide"><label for="dp_context">Cluster</label>${ctxSel}
        <div class="fh">From your kubeconfig. kubectl and helm run on this machine with your own access; nothing else gets a credential.</div></div>
      ${fld("namespace", "Namespace", F.namespace)}
      ${fld("release", "Release name", F.release)}
      <div class="wide">${fld("image", "Image", F.image, "Build it from the repo's Dockerfile and push it to a registry your cluster pulls from.")}</div>
      <div class="field wide"><label>Size</label><div class="seg dp-seg">${sizes}</div></div>
      ${fld("storage_gi", "Storage (GiB)", F.storage_gi, "Plans, artifacts and the audit log, on a persistent volume.", 'type="number" min="1" max="2048"')}
      ${fld("storage_class", "Storage class", F.storage_class, "Empty: the cluster's default.", 'placeholder="cluster default"')}
      ${fld("existing_secret", "Credentials from a Secret", F.existing_secret, "Optional. Model keys and warehouse passwords as a Kubernetes Secret in the namespace; read inside the cluster only.", 'placeholder="e.g. tsh-keys"')}
      <div class="field"><label>Reach it</label><div class="seg dp-seg"><button class="${F.expose === "cluster" ? "on" : ""}" data-d="expose" data-id="cluster">Inside the cluster</button>
        <button class="${F.expose === "ingress" ? "on" : ""}" data-d="expose" data-id="ingress">Ingress</button></div>
        ${F.expose === "ingress" ? `<input class="in" style="margin-top:8px" id="dp_host" data-f="host" value="${esc(F.host)}" placeholder="tsh.example.internal" spellcheck="false">` : `<div class="fh">A ClusterIP service; open it with kubectl port-forward.</div>`}</div>
    </div>
    ${checksHtml()}
    ${D.rendered ? `<details class="dp-values" ${D.showValues ? "open" : ""}><summary data-d="values">values.yaml and the helm command</summary>
      <pre class="code">${esc(D.rendered.values_yaml)}</pre>
      <div class="dp-cmd"><span class="mono">${esc(D.rendered.command)}</span><button class="sm" data-d="copy-cmd">Copy</button></div></details>` : ""}
    ${D.confirm ? `<div class="dp-confirm"><div><b>Install TimeSeries Harness on ${esc(F.context)}?</b> This runs, with your kubeconfig:</div>
      <div class="mono dp-cmdline">${esc(D.rendered?.command || "")}</div>
      <div class="factions"><button data-d="confirm-no">Cancel</button><button class="primary" data-d="install-go">Install now</button></div></div>` : ""}
    <div class="factions"><button data-d="download">values.yaml ↓</button><span class="spacer"></span>
      <button data-d="check" ${D.checking || !ctxs.length ? "disabled" : ""}>${D.checking ? "Checking…" : "Check cluster"}</button>
      <button class="primary" data-d="install" ${!checksPassed() || D.checking ? "disabled" : ""} title="${checksPassed() ? "" : "Check the cluster first"}">Install</button></div>
  </div>`;
}
function checksPassed() {
  const ids = (D.info?.checks || []).map((c) => c.id);
  return ids.length && ids.every((id) => ["ok", "warn"].includes(D.checks[id]?.status));
}
function checksHtml() {
  if (!Object.keys(D.checks).length) return "";
  const rows = D.info.checks.map((c) => {
    const r = D.checks[c.id];
    const st = r === "run" ? "run" : r?.status || "wait";
    return `<div class="dp-check ${st}"><span class="dic">${st === "run" ? `<span class="spin"></span>` : CHECK_ICON[st] || ""}</span>
      <span class="dl">${esc(c.label)}</span><span class="dd">${r && r !== "run" ? esc(r.detail) : st === "run" ? "checking…" : ""}</span>
      ${r && r !== "run" && r.ms != null ? `<span class="dms">${r.ms < 1000 ? `${r.ms} ms` : `${(r.ms / 1000).toFixed(1)} s`}</span>` : `<span class="dms"></span>`}</div>`;
  }).join("");
  const done = D.info.checks.every((c) => D.checks[c.id] && D.checks[c.id] !== "run");
  const head = done ? (checksPassed() ? badge("ok", "ready to install") : badge("critical", "fix the red rows first")) : badge("info", "checking");
  return `<div class="dp-checks"><div class="dsec-h"><h3>Cluster check</h3>${head}</div>${rows}</div>`;
}

function dockerHtml() {
  const v = D.info.chart.version;
  const build = `docker build -t timeseries-harness:${v} .`;
  const run = `docker run -d --name tsh -p 8765:8765 -v tsh-workspace:/workspace --env-file .env timeseries-harness:${v}`;
  const box = (t, c, id) => `<div class="field wide"><label>${t}</label><div class="dp-cmd"><span class="mono">${esc(c)}</span><button class="sm" data-d="copy" data-id="${id}">Copy</button></div></div>`;
  return `<div class="form dp-form"><div class="fgrid">
      ${box("1 · Build the image (from the repo)", build, "b")}
      ${box("2 · Run it", run, "r")}
      <div class="field wide"><div class="fh">The workspace volume keeps plans, artifacts and the audit log. Put model keys and passwords in <span class="mono">.env</span>
        (referenced from tsh.yaml as <span class="mono">\${env:NAME}</span>). Choose connectors at build time: <span class="mono">--build-arg EXTRAS="web anthropic azure databricks"</span>.
        Behind a proxy that inspects TLS: <span class="mono">--secret id=ca,src=corp-ca.pem</span>.</div></div></div></div>`;
}

// ---------------------------------------------------------------------------------------------------- install
const fmtSecs = (s) => `${Math.floor(s / 60)}:${String(Math.floor(s % 60)).padStart(2, "0")}`;
const POD_CLASS = { Running: "ok", ContainerCreating: "info", Pending: "neutral", PodInitializing: "info" };
function installHtml() {
  const j = D.job, F = j?.form || D.form;
  const back = `<div class="crumbs"><a data-d="back">← Deploy</a></div>`;
  if (!j) return back + `<div class="testing"><span class="spin"></span> Starting…</div>`;
  const secs = ((j.ended || Date.now() / 1000) - j.started);
  const state = j.done ? (j.ok ? badge("ok", "running") : badge("critical", "failed")) : badge("info", "installing");
  const steps = j.steps.map((s) => {
    const cls = s.status === "run" ? "run" : s.status === "ok" ? "done" : s.status === "fail" ? "err" : "wait";
    const ic = s.status === "run" ? `<span class="spin"></span>` : s.status === "ok" ? "✓" : s.status === "fail" ? "✕" : "";
    return `<div class="step dp-step ${cls}"><span class="sic">${ic}</span><span class="stx">${esc(s.label)}</span>${s.secs != null ? `<span class="sms">${s.secs}s</span>` : ""}
      ${s.detail ? `<div class="dp-sd mono">${esc(s.detail)}</div>` : ""}</div>`;
  }).join("");
  const pods = (j.pods || []).map((p) => `<div class="dp-pod"><div class="plogo" style="--bc:${BRAND_MARKS.kubernetes.color}">${brandMark("kubernetes")}</div>
      <div style="min-width:0"><div class="cn"><span class="mono">${esc(p.name)}</span> ${badge(POD_CLASS[p.status] || "critical", p.status)} ${p.ready ? badge("ok", "ready 1/1") : badge("neutral", "ready 0/1")}</div>
        <div class="cw">${esc(p.image)} · node ${esc(p.node || "—")} · restarts ${esc(p.restarts)}</div></div></div>`).join("");
  const evs = (j.events || []).map((e) => `<div class="dp-ev ${e.type === "Warning" ? "w" : ""}"><span class="er">${esc(e.reason)}</span><span>${esc(e.message)}</span></div>`).join("");
  const done = j.done && j.ok ? `<div class="result ok dp-done"><div class="rh">✓ TimeSeries Harness is running on ${esc(F.context)}</div>
      <div class="small" style="color:var(--text-2);margin-top:4px">Namespace ${esc(F.namespace)} · release ${esc(F.release)} · ${esc(F.image)}</div>
      <div class="dp-cmd" style="margin-top:8px"><span class="mono">${esc(j.access.port_forward)}</span><button class="sm" data-d="copy-pf">Copy</button></div>
      <div class="small" style="color:var(--text-2);margin-top:6px">then open <span class="mono">${esc(j.access.url)}</span> · test it any time: <span class="mono">${esc(j.access.test)}</span></div></div>
      <div class="factions"><button data-d="back">Back to Deploy</button></div>`
    : j.done ? `<div class="result bad"><div class="rh">✕ The install did not finish</div><div class="err">${esc(j.error)}</div></div>
      <div class="factions"><button data-d="back">Back to Deploy</button><button class="primary" data-d="retry">Try again</button></div>` : "";
  return `${back}<div class="dsec-h dp-ih"><div class="plogo" style="--bc:${BRAND_MARKS.kubernetes.color}">${brandMark("kubernetes")}</div>
      <div><h3>Installing ${esc(F.release)} on ${esc(F.context)}</h3><div class="muted small mono">namespace ${esc(F.namespace)} · ${esc(F.image)}</div></div>
      <span class="spacer"></span>${state}<span class="tag dp-clock">${fmtSecs(secs)}</span></div>
    <div class="dp-steps">${steps}</div>
    ${pods ? `<div class="dsec" style="margin-top:14px"><div class="dsec-h"><h3>Pod</h3></div>${pods}</div>` : ""}
    ${evs ? `<div class="dp-evlog"><div class="dsec-h"><h3>Cluster events</h3></div>${evs}</div>` : ""}
    ${done}`;
}

// ---------------------------------------------------------------------------------------------------- render / bind
function deployRender() {
  const body = $("#dbody");
  if (!D.info) { body.innerHTML = `<div class="testing"><span class="spin"></span> Looking for kubectl, helm and your clusters…</div>`; return; }
  body.innerHTML = D.view === "install" ? installHtml() : deployHome();
  bindDeploy();
}
function live() { $("#dbody").classList.add("still"); deployRender(); }

function readDeployForm() {
  $$("[data-f]").forEach((el) => { const k = el.dataset.f; D.form[k] = k === "storage_gi" ? Number(el.value || 0) : el.value.trim(); });
}
async function renderValues() {
  try { D.rendered = await api("/api/deploy/render", { body: { form: D.form } }); } catch (e) { D.rendered = null; toast(e.message, 5000); }
}
async function runChecks() {
  readDeployForm();
  D.checking = true; D.confirm = false; D.checks = {};
  for (const c of D.info.checks) D.checks[c.id] = undefined;
  await renderValues();
  if (!D.rendered) { D.checking = false; D.checks = {}; return deployRender(); }
  D.info.checks.forEach((c) => { D.checks[c.id] = null; });
  for (const [i, c] of D.info.checks.entries()) {
    D.checks[c.id] = "run"; live();
    if (i === 0) $(".dp-checks")?.scrollIntoView({ block: "start", behavior: "smooth" });
    try { D.checks[c.id] = await api(`/api/deploy/check/${c.id}`, { body: { form: D.form }, timeout: 60000 }); }
    catch (e) { D.checks[c.id] = { status: "fail", detail: e.message }; }
    live();
  }
  D.checking = false; live();
}
async function startInstall() {
  try {
    const r = await api("/api/deploy/install", { body: { form: D.form, confirm: true } });
    D.jobId = r.id; D.job = null; D.view = "install"; D.confirm = false;
    deployRender(); pollJob();
  } catch (e) { toast(e.message, 6000); }
}
async function pollJob() {
  clearTimeout(D.timer);
  if (!D.jobId) return;
  try { D.job = await api(`/api/deploy/installs/${D.jobId}`, { timeout: 15000 }); } catch (e) { toast(e.message, 4000); }
  if (S.tab === "deploy" && D.view === "install" && $("#drawer").classList.contains("open")) live();
  if (!D.job?.done) D.timer = setTimeout(pollJob, 600);
  else { deployReleases(); }
}

function bindDeploy() {
  $$("#dbody [data-f]").forEach((el) => el.addEventListener("change", () => {
    readDeployForm(); D.checks = {}; D.confirm = false; D.rendered = null;
    if (el.dataset.f === "context") deployReleases().then(deployRender); else deployRender();
  }));
  $$("#dbody [data-d]").forEach((el) => el.addEventListener("click", async (ev) => {
    const act = el.dataset.d;
    if (act === "values") { ev.preventDefault(); D.showValues = !D.showValues; return deployRender(); }
    if (act === "target") { D.target = el.dataset.id; return deployRender(); }
    if (act === "size" || act === "expose") { readDeployForm(); D.form[act] = el.dataset.id; D.checks = {}; D.rendered = null; D.confirm = false; return deployRender(); }
    if (act === "check") return runChecks();
    if (act === "install") { readDeployForm(); await renderValues(); D.confirm = true; deployRender(); return $(".dp-confirm")?.scrollIntoView({ block: "center", behavior: "smooth" }); }
    if (act === "confirm-no") { D.confirm = false; return deployRender(); }
    if (act === "install-go") return startInstall();
    if (act === "retry") { D.view = "home"; D.checks = {}; D.job = null; return deployRender(); }
    if (act === "back") { D.view = "home"; clearTimeout(D.timer); await deployReleases(); return deployRender(); }
    if (act === "copy-cmd") return navigator.clipboard?.writeText(D.rendered?.command || "").then(() => toast("Copied"));
    if (act === "copy-pf") return navigator.clipboard?.writeText(D.job?.access?.port_forward || "").then(() => toast("Copied"));
    if (act === "copy") return navigator.clipboard?.writeText(el.previousElementSibling?.textContent || "").then(() => toast("Copied"));
    if (act === "download") {
      readDeployForm();
      try {
        const r = await fetch("/api/deploy/values.yaml", { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify({ form: D.form }) });
        if (!r.ok) throw new Error((await r.json()).detail || r.statusText);
        const a = document.createElement("a"); a.href = URL.createObjectURL(new Blob([await r.text()], { type: "application/x-yaml" }));
        a.download = `${D.form.release}-values.yaml`; a.click(); URL.revokeObjectURL(a.href);
      } catch (e) { toast(e.message, 5000); }
      return;
    }
    if (act === "rel-edit") { D.form.release = el.dataset.r; D.form.namespace = el.dataset.ns; D.checks = {}; D.rendered = null; return deployRender(); }
    if (act === "rel-rm") { D.uninstall = { release: el.dataset.r, namespace: el.dataset.ns }; return deployRender(); }
    if (act === "rm-cancel") { D.uninstall = null; return deployRender(); }
    if (act === "rm-go") {
      try {
        const r = await api("/api/deploy/uninstall", { body: { form: { context: D.form.context, ...D.uninstall }, confirm: true }, timeout: 150000 });
        toast(r.kept, 6000);
      } catch (e) { toast(e.message, 6000); }
      D.uninstall = null; await deployReleases(); return deployRender();
    }
  }));
}

window.Deploy = {
  async refresh() { await deployRefresh(); if (D.jobId && D.job && !D.job.done) pollJob(); },
  render: deployRender,
  open() { D.view = D.jobId && D.job && !D.job.done ? "install" : D.view; },
};
