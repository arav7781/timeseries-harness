/* The hero's architecture board: the harness drawn as an isometric circuit board. Raised blocks carry the real logos of
   the sources it connects to (they cycle through the catalog), regions group the planning engines, a large chip is the
   agent, and wires carry light pulses in the direction data flows: your data, quality, planning, the agent, the ways you
   reach it, and scheduled jobs writing back into the lake. The list beside it names the six stages; pointing at one
   lights its part of the board, and left alone the board walks the stages by itself. While the agent works, the stage it
   is in lights up (driven by the pipeline rail). One flat board under a 2D matrix (true isometric, 2:1), no libraries;
   motion stops under prefers-reduced-motion. */
"use strict";

const FLOW_STAGES = [
  { key: "data", name: "Data sources", icon: "db", pitch: "Connects to your lake, warehouse or database", stages: ["connect"], dynamic: "connections" },
  { key: "clean", name: "Quality & lakehouse", icon: "clean", pitch: "Checks and fixes the data before it is used", stages: ["clean"],
    groups: [["Load & profile", ["tools.data"]], ["Quality checks", ["quality"]], ["Medallion lake", ["lakehouse"]], ["Spark jobs", ["tools.dataeng"]]] },
  { key: "plan", name: "Planning engines", icon: "plan", pitch: "Forecasts, reconciles and sets inventory", stages: ["forecast", "reconcile", "optimize"],
    groups: [["Model zoo", ["forecasting.models"]], ["Forecast", ["tools.forecast"]], ["Inventory", ["tools.inventory"]], ["What-ifs", ["tools.scenarios"]], ["Exceptions", ["exceptions"]]] },
  { key: "agent", name: "Agent & guardrails", icon: "agent", pitch: "Shows where every number came from, asks before acting", stages: ["explain"],
    groups: [["Agent loop", ["core.agents", "assistant"]], ["Tools + approvals", ["core.tools", "governance"]], ["LLM router", ["llm.core", "llm.openai", "llm.router", "llm.scripted"]],
      ["Skills", ["core.skills", "knowledge"]], ["Session log", ["core.sessions", "core.artifacts", "core.artifact-tools"]]] },
  { key: "execute", name: "Execution & jobs", icon: "clock", pitch: "Runs scheduled jobs here or on Databricks", stages: ["execute"],
    groups: [["Trading network", ["network"]], ["Playbooks", ["playbooks"]], ["Scheduler", ["scheduler"]], ["Automation", ["automation"]]] },
  { key: "ui", name: "Interfaces", icon: "api", pitch: "Answers in chat, over REST, MCP or the command line", stages: [],
    tiles: [{ label: "Chat agent", note: "this page" }, { label: "REST + SSE", note: "/api" }, { label: "MCP server", note: "tsh mcp" }, { label: "CLI", note: "tsh" }] },
];
const FLOW_STATE_WORD = { running: "working now", done: "used this turn", failed: "a step failed", idle: "" };
const FLOW_ICON = {
  db: '<ellipse cx="10" cy="5" rx="6" ry="2.2"/><path d="M4 5v10c0 1.2 2.7 2.2 6 2.2s6-1 6-2.2V5M4 10c0 1.2 2.7 2.2 6 2.2s6-1 6-2.2"/>',
  clean: '<path d="M3.5 4.5h13l-5 6.2v4.8l-3 1.5v-6.3z"/>',
  plan: '<path d="M3 15.5 7.5 10l3 3L17 5.5"/><path d="M13 5.5h4v4"/>',
  agent: '<rect x="5.5" y="5.5" width="9" height="9" rx="2"/><path d="M8.5 2.5v3M11.5 2.5v3M8.5 14.5v3M11.5 14.5v3M2.5 8.5h3M2.5 11.5h3M14.5 8.5h3M14.5 11.5h3"/>',
  clock: '<circle cx="10" cy="10" r="6.5"/><path d="M10 6.5V10l2.5 1.6"/>',
  api: '<path d="M7.5 4.5c-2 0-2 1.5-2 3s-1 2.5-2 2.5c1 0 2 1 2 2.5s0 3 2 3M12.5 4.5c2 0 2 1.5 2 3s1 2.5 2 2.5c-1 0-2 1-2 2.5s0 3-2 3"/>',
  chat: '<path d="M4 4.5h12v8.5H9l-4 3v-3H4z"/>',
  mcp: '<path d="M7 3.5v4M13 3.5v4M5 7.5h10V10a5 5 0 0 1-10 0zM10 15v2.5"/>',
  box: '<path d="M3.5 6.5 10 3l6.5 3.5v7L10 17l-6.5-3.5z"/><path d="M3.5 6.5 10 10l6.5-3.5M10 10v7"/>',
  whatif: '<path d="M5 3.5v13M5 10h4.5a4 4 0 0 0 4-4V3.5M13.5 16.5v-3.5"/><circle cx="13.5" cy="12" r="1.6"/>',
  spark: '<path d="M10 2.5c.6 3.9 3.6 6.9 7.5 7.5-3.9.6-6.9 3.6-7.5 7.5-.6-3.9-3.6-6.9-7.5-7.5 3.9-.6 6.9-3.6 7.5-7.5z"/>',
  check: '<path d="M4 10.5 8 14.5 16 6"/>',
  zoo: '<rect x="3" y="3" width="5.5" height="5.5" rx="1"/><rect x="11.5" y="3" width="5.5" height="5.5" rx="1"/><rect x="3" y="11.5" width="5.5" height="5.5" rx="1"/><rect x="11.5" y="11.5" width="5.5" height="5.5" rx="1"/>',
  add: '<path d="M10 5v10M5 10h10"/>',
};
const FLOW_SOURCE_LABEL = { adls: "Azure Data Lake", s3: "Amazon S3", gcs: "Google Cloud Storage", local: "Local folder", delta: "Delta Lake", databricks: "Databricks",
  snowflake: "Snowflake", bigquery: "BigQuery", athena: "AWS Athena", postgres: "PostgreSQL", mysql: "MySQL", mssql: "SQL Server", redshift: "Amazon Redshift" };
const flowIcon = (k) => `<svg viewBox="0 0 20 20" aria-hidden="true">${FLOW_ICON[k] || ""}</svg>`;

// the board, in its own flat coordinates (x runs up-right on screen, y down-right)
const ISO = {
  W: 800, H: 520,
  regions: [
    { g: "data", x: 0, y: 0, w: 300, h: 180, label: "Your data", dashed: true },
    { g: "plan", x: 0, y: 280, w: 360, h: 220, label: "Planning engines ↗" },
  ],
  keys: [
    { g: "data", x: 28, y: 62, tag: "Lake", at: "top", cycle: ["adls", "s3", "gcs", "delta"] },
    { g: "data", x: 118, y: 62, tag: "Lakehouse", at: "top", cycle: ["databricks", "snowflake", "bigquery", "redshift"] },
    { g: "data", x: 208, y: 62, tag: "Database", at: "top", cycle: ["postgres", "mysql", "mssql", "athena"] },
    { g: "plan", x: 28, y: 336, tag: "Forecast", at: "top", icon: "plan" },
    { g: "plan", x: 128, y: 336, tag: "Inventory", at: "top", icon: "box" },
    { g: "plan", x: 228, y: 336, tag: "What-if", at: "top", icon: "whatif" },
    { g: "agent", x: 440, y: 190, tag: "LLM", at: "left", icon: "spark" },
    { g: "execute", x: 440, y: 34, tag: "Jobs", at: "left", mark: "databricks" },
    { g: "ui", x: 560, y: 180, tag: "Chat", at: "top", icon: "chat" },
    { g: "ui", x: 640, y: 180, tag: "REST", at: "top", icon: "api" },
    { g: "ui", x: 720, y: 180, tag: "MCP", at: "top", icon: "mcp" },
  ],
  bars: [
    { g: "clean", x: 20, y: 206, w: 254, icon: "check", text: "Quality checks · auto-fix" },
    { g: "plan", x: 28, y: 428, w: 300, icon: "zoo", text: "Model zoo:", cycle: ["AutoETS", "AutoARIMA", "LightGBM", "Croston", "Theta", "Chronos-2"] },
    { g: "execute", x: 520, y: 44, w: 224, icon: "clock", text: "Scheduled runs · cron" },
  ],
  chip: { g: "agent", x: 420, y: 290, w: 220, h: 180 },
  // drawn from source to target: the pulse runs the way the data flows
  wires: [
    { g: "clean", d: "M150,180 V206" },
    { g: "clean", d: "M150,250 V280" },
    { g: "plan", d: "M360,390 H420" },
    { g: "agent", d: "M470,250 V290" },
    { g: "ui", d: "M590,290 V240" }, { g: "ui", d: "M640,330 H670 V240" }, { g: "ui", d: "M640,380 H750 V240" },
    { g: "execute", d: "M530,290 V88" },
    { g: "execute", d: "M440,64 H300" },
  ],
};
const K = 60; // keycap size

const Flow = {
  meta: null, conns: [], states: {}, busy: false, instances: new Set(), loading: null,
  reduced: window.matchMedia ? window.matchMedia("(prefers-reduced-motion: reduce)").matches : false,

  load(force = false) {
    if (this.loading && !force) return this.loading;
    this.loading = (async () => {
      const [pl, cn] = await Promise.all([api("/api/settings/plugins", { timeout: 15000 }).catch(() => null), api("/api/settings/connections", { timeout: 15000 }).catch(() => null)]);
      if (pl) this.meta = Object.fromEntries(pl.plugins.map((p) => [p.id, p]));
      else if (!this.meta) this.meta = {};
      if (cn) this.conns = cn.connections;
      this.prune();
      this.instances.forEach((inst) => inst.refresh());
    })();
    return this.loading;
  },

  prune() { this.instances.forEach((inst) => { if (!inst.host.isConnected) inst.destroy(); }); },

  tilesFor(L) {
    if (L.tiles) return L.tiles.map((t) => ({ ...t, on: true, tools: [], plugins: [] }));
    if (L.dynamic === "connections") return this.conns.map((c) => ({ label: c.name, note: FLOW_SOURCE_LABEL[c.provider] || String(c.kind || ""), on: true, tools: [], plugins: [], conn: c }));
    return L.groups.map(([label, ids]) => {
      const ps = ids.map((id) => this.meta?.[id]).filter(Boolean);
      const tools = ps.flatMap((p) => p.tools || []);
      const on = ps.some((p) => p.running);
      return { label, note: !on ? "off" : tools.length ? `${tools.length} tool${tools.length === 1 ? "" : "s"}` : "service", on, tools, plugins: ps };
    }).filter((t) => t.plugins.length || !this.meta || !Object.keys(this.meta).length);
  },

  layerState(L) {
    const st = L.stages.map((s) => this.states[s] || "idle");
    if (st.includes("running")) return "running";
    if (L.key === "agent" && this.busy) return "running";
    if (st.includes("failed")) return "failed";
    if (st.includes("done")) return "done";
    if (L.key === "ui" && this.busy) return "done";
    return "idle";
  },

  // one line under a stage in the hero list: what is behind it right now
  metaLine(L) {
    const tiles = this.tilesFor(L);
    if (L.dynamic === "connections") return tiles.length ? `${tiles.length} connected · ${tiles.slice(0, 3).map((t) => t.label).join(", ")}` : "nothing connected yet · ADLS, S3, Databricks, SQL…";
    if (L.tiles) return tiles.map((t) => t.label).join(" · ");
    const tools = tiles.reduce((n, t) => n + t.tools.length, 0);
    return `${tools ? `${tools} tools · ` : ""}${tiles.map((t) => t.label).join(", ")}`;
  },

  sync(states, busy) {
    this.states = states || {};
    this.busy = !!busy;
    this.instances.forEach((inst) => inst.paint());
  },

  mount(host, opts = {}) {
    this.prune();
    const inst = new IsoBoard(host, opts);
    this.instances.add(inst);
    inst.build();
    if (!this.meta) this.load();
    return inst;
  },
};

class IsoBoard {
  constructor(host, opts) {
    this.host = host;
    this.opts = opts;
    this.hot = null; this.userActive = false; this.visible = true; this.timers = [];
  }

  destroy() {
    clearTimeout(this.tourT); this.timers.forEach(clearInterval); cancelAnimationFrame(this.raf);
    if (this.ro) this.ro.disconnect();
    if (this.io) this.io.disconnect();
    Flow.instances.delete(this);
  }

  build() {
    const { W, H } = ISO;
    const tagHtml = (k) => `<span class="iso-tag at-${k.at}">${esc(k.tag)}</span>`;
    const keyHtml = (k, i) => {
      const face = k.cycle ? brandMark(k.cycle[0]) : k.mark ? brandMark(k.mark) : flowIcon(k.icon);
      const title = k.cycle ? FLOW_SOURCE_LABEL[k.cycle[0]] : k.mark ? FLOW_SOURCE_LABEL[k.mark] : k.tag;
      return `<div class="iso-el iso-key ${k.mark || k.cycle ? "has-mark" : ""}" data-g="${k.g}" data-i="${i}" style="left:${k.x}px;top:${k.y}px;width:${K}px;height:${K}px" title="${esc(title)}">
        <span class="face">${face}</span>${tagHtml(k)}</div>`;
    };
    this.host.innerHTML = `<div class="iso ${Flow.reduced ? "still" : ""}">
      <div class="iso-board" style="width:${W}px;height:${H}px">
        <div class="iso-floor" aria-hidden="true"></div>
        ${ISO.regions.map((r) => `<div class="iso-el iso-region ${r.dashed ? "dashed" : ""}" data-g="${r.g}" style="left:${r.x}px;top:${r.y}px;width:${r.w}px;height:${r.h}px"><span class="iso-rl">${esc(r.label)}</span></div>`).join("")}
        <svg class="iso-wires" viewBox="0 0 ${W} ${H}" width="${W}" height="${H}" aria-hidden="true">
          ${ISO.wires.map((w) => `<g class="iso-el iso-wire" data-g="${w.g}"><path class="wb" d="${w.d}"/><path class="wp" d="${w.d}"/></g>`).join("")}
        </svg>
        <div class="iso-el iso-chip" data-g="${ISO.chip.g}" style="left:${ISO.chip.x}px;top:${ISO.chip.y}px;width:${ISO.chip.w}px;height:${ISO.chip.h}px">
          <i class="pads"></i><i class="bus"></i><span class="ct">Agent<br>guardrails</span><span class="cs" aria-hidden="true">${flowIcon("agent")}</span></div>
        ${ISO.bars.map((b, i) => `<div class="iso-el iso-bar" data-g="${b.g}" data-b="${i}" style="left:${b.x}px;top:${b.y}px;width:${b.w}px">${flowIcon(b.icon)}<span>${esc(b.text)}</span>${b.cycle ? ` <b class="cyc">${esc(b.cycle[0])}</b>` : ""}</div>`).join("")}
        ${ISO.keys.map(keyHtml).join("")}
      </div>
    </div>`;
    this.root = this.host.querySelector(".iso");
    this.board = this.host.querySelector(".iso-board");
    // the pulse on each wire: one bright dash that runs the wire's length, then rests
    $$(".iso-wire", this.board).forEach((g, i) => {
      const p = g.querySelector(".wp"), L = p.getTotalLength(), dash = Math.min(22, Math.max(10, L * 0.45));
      p.style.strokeDasharray = `${dash.toFixed(1)} ${(L + 60).toFixed(1)}`;
      p.style.setProperty("--o0", dash.toFixed(1));
      p.style.setProperty("--o1", (-L).toFixed(1));
      p.style.animationDuration = `${(1.5 + L / 120).toFixed(2)}s`;
      p.style.animationDelay = `-${((i * 0.61) % 2.2).toFixed(2)}s`;
    });
    this.fit();
    this.bind();
    this.renderList();
    this.paint();
    if (window.IntersectionObserver) {
      this.io = new IntersectionObserver(([e]) => { this.visible = e.isIntersecting; }, { threshold: 0.05 });
      this.io.observe(this.host);
    }
    if (!Flow.reduced) { this.startTour(); this.startCycling(); }
  }

  refresh() { this.renderList(); this.paint(); }

  // fit the board's content into the free space beside the copy (or the whole box when stacked)
  fit() {
    if (!this.board || !this.host.isConnected) return;
    const hb = this.host.getBoundingClientRect();
    if (!hb.width) return;
    const copy = this.opts.copy && this.opts.copy.getBoundingClientRect();
    const beside = copy && copy.width && copy.right < hb.left + hb.width * 0.6;
    const x0 = beside ? copy.right - hb.left + 8 : 0, avW = hb.width - x0, avH = hb.height;
    // content extents in projected units: sum = x + y (across), diff = y - x (down)
    let sMin = Infinity, sMax = -Infinity, dMin = Infinity, dMax = -Infinity;
    const take = (x, y, w, h) => [[x, y], [x + w, y], [x, y + h], [x + w, y + h]].forEach(([a, b]) => { sMin = Math.min(sMin, a + b); sMax = Math.max(sMax, a + b); dMin = Math.min(dMin, b - a); dMax = Math.max(dMax, b - a); });
    ISO.regions.forEach((r) => take(r.x, r.y, r.w, r.h));
    ISO.keys.forEach((k) => take(k.x - (k.at === "left" ? 70 : 0), k.y - (k.at === "top" ? 30 : 0), K + (k.at === "right" ? 70 : 0), K + 14));
    ISO.bars.forEach((b) => take(b.x, b.y, b.w, 46));
    take(ISO.chip.x, ISO.chip.y, ISO.chip.w, ISO.chip.h + 16);
    const c = Math.SQRT1_2, cw = (sMax - sMin) * c, ch = (dMax - dMin) * c * 0.5;
    const s = Math.max(0.42, Math.min(1.08, (avW - 24) / cw, (avH - 24) / ch));
    const tx = x0 + (avW - cw * s) / 2 - sMin * c * s, ty = (avH - ch * s) / 2 - dMin * c * 0.5 * s;
    const a = c * s, b = -c * 0.5 * s, cc = c * s, d = c * 0.5 * s;
    this.board.style.transform = `matrix(${a.toFixed(5)}, ${b.toFixed(5)}, ${cc.toFixed(5)}, ${d.toFixed(5)}, ${tx.toFixed(1)}, ${ty.toFixed(1)})`;
    this.root.style.setProperty("--iso-s", s.toFixed(3));
  }

  // the stage list in the hero copy: icon, pitch, a live line of what is behind it
  renderList() {
    const ul = this.opts.list;
    if (!ul) return;
    ul.innerHTML = FLOW_STAGES.map((L) => `<li class="hl" data-key="${L.key}" tabindex="0">
        <span class="hl-i">${flowIcon(L.icon)}</span>
        <span class="hl-b"><span class="hl-t">${esc(L.pitch)}</span><span class="hl-m">${esc(Flow.metaLine(L))}</span></span>
        <i class="hl-st" aria-hidden="true"></i></li>`).join("");
    $$(".hl", ul).forEach((li) => {
      const hold = () => this.hold(li.dataset.key);
      li.addEventListener("mouseenter", hold);
      li.addEventListener("focus", hold);
      li.addEventListener("click", () => this.opts.onPick && this.opts.onPick(li.dataset.key));
      li.addEventListener("keydown", (e) => { if (e.key === "Enter") { e.preventDefault(); this.opts.onPick && this.opts.onPick(li.dataset.key); } });
    });
    if (!ul.dataset.bound) {
      ul.dataset.bound = "1";
      ul.addEventListener("mouseleave", () => this.release());
      ul.addEventListener("focusout", (e) => { if (!ul.contains(e.relatedTarget)) this.release(); });
    }
    this.paint();
  }

  focusKey() {
    if (Flow.busy) {
      const live = FLOW_STAGES.filter((L) => L.key !== "ui" && L.key !== "agent").find((L) => Flow.layerState(L) === "running");
      return live ? live.key : "agent";
    }
    return this.hot;
  }

  paint() {
    if (!this.root) return;
    const key = this.focusKey();
    this.root.classList.toggle("focused", !!key);
    this.root.classList.toggle("busy", Flow.busy);
    $$(".iso-el", this.board).forEach((el) => {
      const g = el.dataset.g, L = FLOW_STAGES.find((x) => x.key === g);
      el.classList.toggle("hot", g === key);
      el.classList.toggle("live", !!L && Flow.layerState(L) === "running");
    });
    const ul = this.opts.list;
    if (ul) $$(".hl", ul).forEach((li) => {
      const L = FLOW_STAGES.find((x) => x.key === li.dataset.key);
      li.classList.toggle("on", li.dataset.key === key);
      li.dataset.state = Flow.layerState(L);
    });
  }

  setHot(key) { if (this.hot !== key) { this.hot = key; this.paint(); } }

  // left alone, the board walks the stages from your data to the interfaces, then rests on the whole picture
  startTour() {
    clearTimeout(this.tourT);
    const steps = [...FLOW_STAGES.map((L) => L.key), null];
    let i = this.hot ? steps.indexOf(this.hot) : -1;
    const step = () => {
      if (!this.host.isConnected) return this.destroy();
      if (this.userActive || Flow.busy || document.hidden || !this.visible) { this.tourT = setTimeout(step, 900); return; }
      i = (i + 1) % steps.length;
      this.setHot(steps[i]);
      this.tourT = setTimeout(step, steps[i] ? 2600 : 3200);
    };
    this.tourT = setTimeout(step, this.hot ? 2600 : 1800);
  }

  hold(key) { this.userActive = true; clearTimeout(this.tourT); this.setHot(key); }
  release() { this.userActive = false; if (!Flow.reduced) this.startTour(); }

  // the source blocks cycle through the connectors in the catalog; the model bar cycles through the model zoo
  startCycling() {
    const idx = ISO.keys.map(() => 0), bidx = ISO.bars.map(() => 0);
    let turn = 0;
    const swap = (el, html, after) => {
      el.classList.add("swap");
      setTimeout(() => { el.innerHTML = html; if (after) after(); el.classList.remove("swap"); }, 260);
    };
    this.timers.push(setInterval(() => {
      if (!this.host.isConnected) return this.destroy();
      if (document.hidden || !this.visible) return;
      const cyc = ISO.keys.map((k, i) => [k, i]).filter(([k]) => k.cycle);
      const [k, i] = cyc[turn % cyc.length];
      turn += 1;
      idx[i] = (idx[i] + 1) % k.cycle.length;
      const el = this.board.querySelector(`.iso-key[data-i="${i}"]`), face = el && el.querySelector(".face");
      if (face) swap(face, brandMark(k.cycle[idx[i]]), () => el.setAttribute("title", FLOW_SOURCE_LABEL[k.cycle[idx[i]]] || ""));
      ISO.bars.forEach((b, j) => {
        if (!b.cycle || turn % 2) return;
        bidx[j] = (bidx[j] + 1) % b.cycle.length;
        const c = this.board.querySelector(`.iso-bar[data-b="${j}"] .cyc`);
        if (c) swap(c, esc(b.cycle[bidx[j]]));
      });
    }, 1500));
  }

  bind() {
    $$(".iso-el:not(.iso-wire)", this.board).forEach((el) => {
      el.addEventListener("mouseenter", () => this.hold(el.dataset.g));
      el.addEventListener("mouseleave", () => this.release());
      el.addEventListener("click", () => this.opts.onPick && this.opts.onPick(el.dataset.g));
    });
    if (window.ResizeObserver) {
      this.ro = new ResizeObserver(() => { cancelAnimationFrame(this.raf); this.raf = requestAnimationFrame(() => this.fit()); });
      this.ro.observe(this.host);
    }
  }
}

window.Flow = Flow;
window.FLOW_STAGES = FLOW_STAGES;
window.addEventListener("tsh:connections", () => Flow.load(true));
window.addEventListener("tsh:rail", (e) => Flow.sync(e.detail.states, e.detail.busy));
