"""REST API + live event stream (SSE) + the single-agent web UI.

Everything the UI shows comes from these endpoints; every action goes through the same tool pipeline (approvals,
guardrails, audit) as agents and playbooks. ``GET /api/events`` streams harness events as they happen: playbook
steps, tool results, agent text, approvals, cases, documents, rule firings.
"""

from __future__ import annotations

import asyncio
import io
import re
import time
from pathlib import Path
from typing import Any

from fastapi import Body, FastAPI, HTTPException, Request
from fastapi.responses import FileResponse, HTMLResponse, JSONResponse, Response, StreamingResponse
from fastapi.staticfiles import StaticFiles

from tsharness.interfaces.common import dumps, jsonable, plugin_table

WEB = Path(__file__).resolve().parent.parent / "web"
# tools whose full result the chat UI renders as a visual (the rest are shown as compact steps)
VISUAL_TOOLS = {"present", "visualize", "draw_diagram", "run_scenario", "assess_disruption", "run_playbook", "run_demo", "control_tower",
                "match_invoices", "draft_purchase_orders", "validate_purchase_orders", "partner_scorecards", "promise_orders", "verify_serialization",
                "compare_reconciliation", "search_knowledge", "approve_purchase_orders", "send_documents", "release_invoices", "estimate_price_elasticity",
                "coldstart_forecast", "list_cases", "audit_trail", "dq_check", "backtest_models", "forecast", "reconcile_forecast",
                "compute_inventory_policy", "simulate_service_level", "profile_dataset", "list_datasets", "load_dataset", "ingest_documents",
                "plan_job", "schedule_job", "list_jobs", "job_runs", "run_job_now", "pause_job", "diagnose_data_layout", "generate_spark_job",
                "check_job_code"}


class EventHub:
    """Fan-out of harness events to SSE subscribers (thread-safe: listeners may fire in tool worker threads)."""

    EVENTS = ("playbook/start", "playbook/step", "playbook/end", "tool/result", "agent/delta", "agent/revision", "turn/start", "turn/end",
              "approval/requested", "approval/decided", "case/opened", "case/updated", "object/created", "object/updated",
              "exception/raised", "rule/fired", "artifact/created", "demo/step", "turn/error", "tools/pre-execute",
              "job/saved", "job/deleted", "job/started", "job/finished", "job/progress", "incident/opened", "incident/updated")

    def __init__(self, ctx: Any) -> None:
        self.ctx = ctx
        self.loop: asyncio.AbstractEventLoop | None = None
        self.subs: set[asyncio.Queue[str]] = set()
        self.recent: list[str] = []
        for ev in self.EVENTS:
            ctx.events.on(ev, self._make(ev), owner="api")

    def _make(self, ev: str) -> Any:
        def fn(*args: Any) -> None:
            try:
                data = self._shape(ev, args)
            except Exception:  # noqa: BLE001 - never break the producer
                return
            if data is None:
                return
            msg = dumps({"event": ev, "ts": time.time(), **data})
            # the stream of one live answer (its text and the reset before a rewrite) is not replayed to a new subscriber
            self.recent = (self.recent + [msg])[-300:] if ev not in ("agent/delta", "agent/revision") else self.recent
            if self.loop is not None:
                for q in list(self.subs):
                    self.loop.call_soon_threadsafe(q.put_nowait, msg)
        return fn

    @staticmethod
    def _shape(ev: str, a: tuple[Any, ...]) -> dict[str, Any] | None:
        if ev == "tool/result":
            call, res, run, secs = a
            if run.agent == "ui":  # the UI's own read calls are not activity
                return None
            brief = {k: v for k, v in list(res.summary.items())[:14] if isinstance(v, (str, int, float, bool, type(None))) or len(str(v)) < 400}
            full = res.summary if (call.name in VISUAL_TOOLS and len(dumps(res.summary)) < 400_000) else brief
            return {"tool": call.name, "is_error": res.is_error, "summary": full, "artifacts": res.artifacts, "agent": run.agent,
                    "session_id": run.session_id, "call_id": run.call_id, "seconds": round(secs, 2)}
        if ev == "tools/pre-execute":
            t, args, run = a
            if run.agent == "ui":
                return None
            brief = {k: (v if len(str(v)) < 200 else str(v)[:200] + "…") for k, v in (args.model_dump() if hasattr(args, "model_dump") else dict(args or {})).items()
                     if v not in (None, [], {})}
            return {"tool": t.name, "risk": t.risk.value, "args": brief, "agent": run.agent, "session_id": run.session_id, "call_id": run.call_id}
        if ev == "agent/delta":
            sid, agent, ch = a
            if ch.type not in ("text-delta",):
                return None
            return {"session_id": sid, "agent": agent, "text": ch.text}
        if ev == "agent/revision":
            sid, agent, unverified = a
            return {"session_id": sid, "agent": agent, "unverified": list(unverified)[:30]}
        if ev == "turn/start":
            s, d = a
            return {"session_id": s.id, "agent": d.name}
        if ev == "turn/end":
            s, r = a
            return {"session_id": s.id, "agent": r.agent, "text": r.text, "steps": r.steps, "tool_calls": r.tool_calls,
                    "verification": r.verification, "error": r.error, "artifacts": r.artifacts}
        if ev in ("approval/requested", "approval/decided"):
            return {"request": a[0].model_dump(mode="json")}
        if ev == "artifact/created":
            m = a[0]
            return {"artifact": m.brief() if hasattr(m, "brief") else str(m)}
        p = a[0] if a else {}
        return p if isinstance(p, dict) else {"payload": str(p)}


def create_app(h: Any) -> FastAPI:
    ctx = h.ctx
    app = FastAPI(title="TimeSeries Harness", version="0.2", description="Agentic forecasting, planning and execution for supply chain.")
    hub = EventHub(ctx)
    state: dict[str, Any] = {"runs": {}, "turns": {}, "tasks": set()}
    ctx.state.setdefault("demo", {"status": "idle", "steps": []})

    def on_pb_end(p: dict[str, Any]) -> None:
        state["runs"].setdefault(p["run_id"], {}).update(p)

    ctx.events.on("playbook/end", on_pb_end, owner="api")

    @app.on_event("startup")
    async def _start() -> None:
        hub.loop = asyncio.get_running_loop()
        await h.start()

    @app.on_event("shutdown")
    async def _stop() -> None:
        await h.stop()

    def ok(obj: Any) -> JSONResponse:
        return JSONResponse(jsonable(obj))

    def _spawn(coro: Any) -> None:
        task = asyncio.create_task(coro)
        state["tasks"].add(task)
        task.add_done_callback(state["tasks"].discard)

    def _last_run_brief() -> Any:
        lr = ctx.playbooks.last_run if ctx.has("playbooks") else None
        if not lr:
            return None
        r = lr["result"]
        return {**{k: v for k, v in lr.items() if k != "result"},
                "kpis": {k: r.get(k) for k in ("dq_score_before", "dq_score_after", "ensemble_vs_baseline", "forecast_total", "horizon",
                                               "coherence_gap_before", "coherence_gap_after", "inventory", "service_level_check", "exceptions")}}

    from tsharness.interfaces.api.settings_routes import register_settings_routes

    register_settings_routes(app, h, ok)
    from tsharness.interfaces.api.incident_routes import register_incident_routes
    from tsharness.interfaces.api.jobs_routes import register_jobs_routes

    register_jobs_routes(app, h, ok)
    register_incident_routes(app, h, ok)
    from tsharness.interfaces.api.deploy_routes import register_deploy_routes

    register_deploy_routes(app, h, ok)

    # ---- system ----------------------------------------------------------------------------------------------
    @app.get("/api/health")
    def health() -> Any:
        return {"ok": True, "profile": ctx.state.get("profile_name")}

    @app.get("/api/overview")
    def overview() -> Any:
        llm = ctx.llm if ctx.has("llm") else None
        out: dict[str, Any] = {
            "profile": ctx.state.get("profile_name"), "home": str(h.home),
            "plugins": plugin_table(h), "tools": len(ctx.tools.all()),
            "agents": [{"name": d.name, "description": d.description, "model": d.model} for d in ctx.agents.list()] if ctx.has("agents") else [],
            "playbooks": ctx.playbooks.list() if ctx.has("playbooks") else [],
            "llm": {"default": llm.default_route, "routes": {k: {"model": a.default_model, "available": getattr(a, "available", True)}
                                                            for k, a in llm.routes().items()},
                    "task_routes": {t: llm.route_for(t) for t in llm.task_routes}, "usage": llm.resolutions} if llm else None,
            "last_run": _last_run_brief(), "demo": ctx.state["demo"], "approval_mode": ctx.approvals.policy.mode,
            "pending_approvals": len(ctx.approvals.pending()),
        }
        if ctx.has("network"):
            out["network"] = {**ctx.network.store.stats(), "partners": len(ctx.network.registry.list()), "cases": ctx.network.work.stats()}
        if ctx.has("exceptions"):
            out["exceptions"] = ctx.exceptions.stats()
        return ok(out)

    @app.get("/api/tools")
    def tools() -> Any:
        return ok([t.describe() for t in sorted(ctx.tools.all(), key=lambda t: t.name)])

    @app.post("/api/tools/{name}")
    async def call_tool(name: str, request: Request, args: dict[str, Any] = Body(default={})) -> Any:
        try:
            ctx.tools.get(name)
        except Exception as e:  # noqa: BLE001
            raise HTTPException(404, str(e)) from e
        agent = request.headers.get("x-tsh-agent", "api")
        res = await ctx.tools.invoke(name, args, agent=agent if agent in ("api", "ui") else "api")
        return ok({"is_error": res.is_error, "summary": res.summary, "artifacts": res.artifacts})

    # ---- playbooks -------------------------------------------------------------------------------------------
    @app.get("/api/playbooks")
    def playbooks() -> Any:
        return ok(ctx.playbooks.list())

    @app.post("/api/playbooks/{name}/run")
    async def run_playbook(name: str, params: dict[str, Any] = Body(default={})) -> Any:
        try:
            ctx.playbooks.get(name)
        except Exception as e:  # noqa: BLE001
            raise HTTPException(404, str(e)) from e
        started = time.time()

        async def go() -> None:
            out = await ctx.playbooks.run(name, params, agent="api")
            state["runs"][out["run_id"]] = out

        _spawn(go())
        return ok({"started": started, "playbook": name})

    @app.get("/api/runs")
    def runs() -> Any:
        return ok({"last_run": _last_run_brief(), "runs": [{k: r.get(k) for k in ("run_id", "playbook", "status", "error", "seconds")}
                                                          for r in state["runs"].values()]})

    @app.get("/api/runs/{run_id}")
    def run_detail(run_id: str) -> Any:
        if run_id not in state["runs"]:
            raise HTTPException(404, "unknown run")
        return ok(state["runs"][run_id])

    # ---- demo ----------------------------------------------------------------------------------------------------
    @app.get("/api/demo")
    def demo_status() -> Any:
        from tsharness.demo import DATASETS, STEPS

        return ok({**ctx.state["demo"], "datasets": DATASETS, "plan": [{"step": a, "title": b, "explain": c} for a, b, c in STEPS]})

    @app.post("/api/demo")
    async def demo_run(body: dict[str, Any] = Body(default={})) -> Any:
        from tsharness.demo import run_demo

        if ctx.state["demo"].get("status") == "running":
            raise HTTPException(409, "the demo is already running")
        ctx.state["demo"] = {"status": "running", "steps": [], "dataset": body.get("dataset", "m5"), "started": time.time()}

        def track(rec: dict[str, Any]) -> None:
            steps = [s for s in ctx.state["demo"]["steps"] if s["step"] != rec["step"]]
            ctx.state["demo"]["steps"] = steps + [rec]

        off = ctx.events.on("demo/step", track, owner="api-demo")

        async def go() -> None:
            try:
                out = await run_demo(h, body.get("dataset", "m5"), horizon=int(body.get("horizon", 8)), network=bool(body.get("network", True)),
                                     agent="demo")
                ctx.state["demo"].update(status="error" if out.get("error") else "done", error=out.get("error"), seconds=out.get("seconds"))
            except Exception as e:  # noqa: BLE001
                ctx.state["demo"].update(status="error", error=f"{type(e).__name__}: {e}")
            finally:
                off()
                ctx.events.emit_nowait("demo/step", {"step": "finished", "status": ctx.state["demo"]["status"], "detail": ctx.state["demo"].get("error") or "",
                                                     "summary": {}, "t": round(time.time() - ctx.state["demo"]["started"], 1)})

        _spawn(go())
        return ok(ctx.state["demo"])

    # ---- composed views for the UI (all numbers come from the run's artifacts) ------------------------------------
    def _last() -> dict[str, Any]:
        lr = ctx.playbooks.last_run if ctx.has("playbooks") else None
        if not lr:
            raise HTTPException(409, "no planning run yet: run the demo or the weekly_forecast playbook first")
        return lr["result"]

    def _json(handle: str | None) -> Any:
        return ctx.artifacts.get_json(handle) if handle and ctx.artifacts.exists(handle) else None

    def _frame(handle: str | None) -> Any:
        return ctx.artifacts.get_frame(handle) if handle and ctx.artifacts.exists(handle) else None

    @app.get("/api/view/plan")
    def view_plan() -> Any:
        r = _last()
        lb = _json(r.get("leaderboard_handle")) or {}
        cl = _frame(r.get("classification_handle"))
        sim = _frame(r.get("simulation_handle"))
        rec = _json(r.get("reconciliation_report_handle")) or {}
        dq1, dq2 = _json(r.get("issues_handle")) or {}, _json(r.get("issues_after_handle")) or {}
        ds = ctx.artifacts.meta(r["dataset_handle"]) if ctx.artifacts.exists(r["dataset_handle"]) else None
        return ok({
            "run": {k: v for k, v in (ctx.playbooks.last_run or {}).items() if k != "result"}, "result": r,
            "dataset": ds.brief() if ds else None,
            "dq": {"before": dq1, "after": dq2},
            "leaderboard": {k: lb.get(k) for k in ("baseline", "config", "honest_holdout", "leaderboard_all_windows", "leaderboard_holdout",
                                                   "metric_descriptions", "timings")},
            "classes": cl["demand_class"].value_counts().to_dict() if cl is not None else {},
            "reconciliation": {k: rec.get(k) for k in ("method", "description", "levels", "nodes", "bottom_series", "shrinkage_lambda",
                                                      "covariance_proxy", "totals_by_level", "coherence_before", "coherence_after")},
            "simulation": sim.to_dict("records") if sim is not None else [],
        })

    @app.get("/api/view/pulse")
    def view_pulse(weeks: int = 52) -> Any:
        """Total demand history + reconciled total forecast (with its 10-90% band) + the weeks with the most
        flagged anomalies: the welcome screen's live chart."""
        lr = ctx.playbooks.last_run if ctx.has("playbooks") else None
        if not lr:
            return ok({"available": False})
        r = lr["result"]
        clean = _frame(r.get("clean_dataset_handle"))
        if clean is None:
            return ok({"available": False})
        tot = clean.groupby("ds")["y"].sum().sort_index().tail(max(8, min(weeks, 260)))
        rec = _frame(r.get("reconciled_handle"))
        fc: list[dict[str, Any]] = []
        if rec is not None and "node" in rec.columns:
            t = rec[rec["node"] == "Total"].sort_values("ds")
            fc = [{"ds": d, "y": float(v), "lo": float(lo) if lo == lo else None, "hi": float(hi) if hi == hi else None}
                  for d, v, lo, hi in zip(t["ds"], t["reconciled"], t.get("q10", t["reconciled"]), t.get("q90", t["reconciled"]), strict=False)]
        else:
            base = _frame(r.get("forecast_handle"))
            if base is not None:
                g = base.groupby("ds")["yhat"].sum()
                fc = [{"ds": d, "y": float(v), "lo": None, "hi": None} for d, v in g.items()]
        an = _frame(r.get("anomalies_handle"))
        marks: list[dict[str, Any]] = []
        if an is not None and len(an):
            cnt = an[an["ds"].isin(tot.index)].groupby("ds").size().sort_values(ascending=False).head(3)
            marks = [{"ds": d, "y": float(tot.loc[d]), "count": int(n)} for d, n in cnt.items()]
        return ok({"available": True, "label": lr.get("label") or lr.get("dataset"), "unit": "units / week",
                   "history": [{"ds": d, "y": float(v)} for d, v in tot.items()], "forecast": fc, "anomalies": marks})

    @app.get("/api/view/series")
    def view_series_list() -> Any:
        r = _last()
        cl = _frame(r.get("classification_handle"))
        pol = _frame(r.get("policy_handle"))
        df = cl[["unique_id", "demand_class", "total"]] if cl is not None else None
        if df is not None and pol is not None:
            df = df.merge(pol[["unique_id", "status", "recommended_order"]], on="unique_id", how="left")
        return ok(df.sort_values("total", ascending=False).to_dict("records") if df is not None else [])

    @app.get("/api/view/series/{uid:path}")
    def view_series(uid: str, history: int = 104) -> Any:
        r = _last()
        clean = _frame(r["clean_dataset_handle"])
        hist = clean[clean["unique_id"] == uid].sort_values("ds").tail(history)
        raw = _frame(r["dataset_handle"])
        raw = raw[raw["unique_id"] == uid].sort_values("ds").tail(history)
        from tsharness.tools._common import bottom_forecast

        base = _frame(r["forecast_handle"])
        models = sorted(base[base["unique_id"] == uid]["model"].unique()) if "model" in base.columns else []
        # the forecast the plan acts on: reconciled when reconciliation ran, else the ensemble
        fc = bottom_forecast(ctx.artifacts, r.get("reconciled_handle") or r["forecast_handle"])
        fc = fc[fc["unique_id"] == uid]
        bt = _frame(r["backtest_handle"])
        bt = bt[(bt["unique_id"] == uid) & (bt["model"] == "Ensemble")] if bt is not None else None
        lb = _json(r.get("leaderboard_handle")) or {}
        w = [x for x in lb.get("weights", []) if x["unique_id"] == uid]
        cl = _frame(r.get("classification_handle"))
        pol = _frame(r.get("policy_handle"))
        an = _frame(r.get("anomalies_handle"))
        mon = _frame(r.get("monitor_handle"))
        one = lambda f: (f[f["unique_id"] == uid].to_dict("records") or [None])[0] if f is not None else None  # noqa: E731
        return ok({
            "unique_id": uid,
            "history": hist[["ds", "y"] + [c for c in ("y_raw", "outlier_capped", "price", "promo") if c in hist.columns]].to_dict("records"),
            "raw": raw[["ds", "y"]].to_dict("records"),
            "forecast": fc.sort_values("ds").to_dict("records"), "models": models, "backtest": bt.to_dict("records") if bt is not None else [],
            "weights": w, "class": one(cl), "policy": one(pol), "monitor": one(mon),
            "anomalies": an[an["unique_id"] == uid].to_dict("records") if an is not None else [],
        })

    @app.get("/api/view/reconcile")
    def view_reconcile(node: str = "Total", history: int = 52) -> Any:
        r = _last()
        rf = _frame(r.get("reconciled_handle"))
        if rf is None:
            raise HTTPException(409, "this run was not reconciled (no hierarchy columns)")
        nodes = rf[["node", "level"]].drop_duplicates()
        sel = rf[rf["node"] == node].sort_values("ds")
        clean = _frame(r["clean_dataset_handle"])
        part = clean if node == "Total" else clean[(clean["unique_id"] == node) | clean["unique_id"].str.startswith(node + "/")]
        hist = part.groupby("ds", as_index=False)["y"].sum().sort_values("ds").tail(history)
        return ok({"node": node, "levels": nodes.groupby("level")["node"].apply(list).to_dict(), "series": sel.to_dict("records"),
                   "history": hist.to_dict("records")})

    @app.get("/api/view/inventory")
    def view_inventory(limit: int = 200) -> Any:
        r = _last()
        pol = _frame(r["policy_handle"])
        order = {"stockout_risk": 0, "reorder_now": 1, "overstock": 2, "ok": 3}
        pol = pol.assign(_o=pol["status"].map(order).fillna(9)).sort_values(["_o", "order_value"], ascending=[True, False]).drop(columns="_o")
        return ok({"summary": r.get("inventory"), "service_level_check": r.get("service_level_check"), "rows": pol.head(limit).to_dict("records"),
                   "total_rows": len(pol)})

    @app.get("/api/view/network")
    def view_network() -> Any:
        from tsharness.network.objects import DOC_DESCRIPTIONS

        net = ctx.network
        docs = net.store.find()
        drafts = [d for d in docs if d.doc_type.value == "purchase_order" and d.status in ("draft", "needs_review", "approved", "rejected")]
        return ok({
            "stats": net.store.stats(), "doc_types": DOC_DESCRIPTIONS,
            "partners": [p.model_dump(mode="json") for p in net.registry.list()],
            "matches": sorted(net.matches.values(), key=lambda m: (m["decision"] != "hold", -m["amount_at_risk"])),
            "drafts": [{**d.brief(), "validation": net.validations.get(d.doc_id)} for d in drafts],
            "customer_orders": [d.brief() for d in docs if d.doc_type.value == "customer_order"],
            "acks_sent": [d.brief() for d in docs if d.doc_type.value == "po_ack" and d.sender == "BUYER"],
            "outbox": sorted(str(p.relative_to(net.outbox)) for p in net.outbox.rglob("*") if p.is_file()) if net.outbox.exists() else [],
        })

    @app.get("/api/meta/reconcile_methods")
    def reconcile_methods() -> Any:
        from tsharness.reconcile.core import METHOD_DESCRIPTIONS

        return ok(METHOD_DESCRIPTIONS)

    @app.get("/api/exceptions")
    def exceptions(status: str | None = "open", limit: int = 300) -> Any:
        q = ctx.exceptions
        items = q.list(status=status or None)
        return ok({"stats": q.stats(), "items": [i.model_dump() for i in items[:limit]]})

    @app.post("/api/exceptions/{eid}")
    def exception_update(eid: str, body: dict[str, Any] = Body(...)) -> Any:
        q, by, note = ctx.exceptions, f"user:{body.get('by') or 'web'}", body.get("note") or ""
        action = body.get("action", "ack")
        if action not in ("ack", "resolve"):
            raise HTTPException(400, "action must be ack or resolve")
        it = q.ack(eid, by=by, note=note) if action == "ack" else q.resolve(eid, by=by, note=note)
        return ok(it.model_dump())

    # ---- sessions / chat --------------------------------------------------------------------------------------
    @app.get("/api/sessions")
    def sessions() -> Any:
        return ok([m.model_dump(mode="json") for m in ctx.sessions.list()[-50:]])

    @app.post("/api/sessions")
    def new_session(body: dict[str, Any] = Body(default={})) -> Any:
        agent = body.get("agent") or ("copilot" if ctx.has("agents") and any(d.name == "copilot" for d in ctx.agents.list()) else "orchestrator")
        s = ctx.sessions.create(agent=agent, title=(body.get("title") or "New conversation")[:80])
        return ok({"id": s.id, "agent": s.meta.agent})

    @app.get("/api/sessions/{sid}")
    def session(sid: str) -> Any:
        s = ctx.sessions.open(sid)
        return ok({"meta": s.meta.model_dump(mode="json"), "events": [e.model_dump(mode="json") for e in s.events][-400:]})

    @app.post("/api/sessions/{sid}/messages")
    async def message(sid: str, body: dict[str, Any] = Body(...)) -> Any:
        s = ctx.sessions.open(sid)
        if not s.of_type("user_message") and s.meta.title in ("", "New conversation", "web chat") and s.path is not None:
            s.meta.title = body["text"].strip().splitlines()[0][:80]
            (s.path.parent / f"{s.id}.meta.json").write_text(s.meta.model_dump_json(indent=2))

        async def go() -> None:
            try:
                r = await ctx.agents.run_turn(s, body["text"], agent=body.get("agent") or s.meta.agent)
                state["turns"][sid] = jsonable(r.__dict__)
            except Exception as e:  # noqa: BLE001 - surfaced to the UI through the event stream
                ctx.events.emit_nowait("turn/error", {"session_id": sid, "error": f"{type(e).__name__}: {e}"})

        _spawn(go())
        return ok({"accepted": True, "session_id": sid})

    # ---- uploads (the agent finds them with list_datasets) -------------------------------------------------------
    @app.post("/api/upload")
    async def upload(request: Request, name: str) -> Any:
        import re

        safe = re.sub(r"[^A-Za-z0-9._-]+", "_", Path(name).name).strip("._") or "upload"
        data = await request.body()
        if len(data) > 200 * 1024 * 1024:
            raise HTTPException(413, "file too large (max 200 MB)")
        d = h.home / "uploads"
        d.mkdir(parents=True, exist_ok=True)
        path = d / safe
        path.write_bytes(data)
        cols: list[str] = []
        try:
            import pandas as pd

            if path.suffix == ".parquet":
                cols = list(pd.read_parquet(path).columns)
            elif path.suffix in (".csv", ".txt"):
                cols = list(pd.read_csv(path, nrows=5).columns)
        except Exception:  # noqa: BLE001 - not tabular
            pass
        return ok({"path": str(path), "name": safe, "bytes": len(data), "columns": cols})

    # ---- approvals ---------------------------------------------------------------------------------------------
    @app.get("/api/approvals")
    def approvals() -> Any:
        a = ctx.approvals
        return ok({"mode": a.policy.mode, "pending": [r.model_dump(mode="json") for r in a.pending()],
                   "history": [r.model_dump(mode="json") for r in a.history[-50:]]})

    @app.post("/api/approvals/{rid}")
    def decide(rid: str, body: dict[str, Any] = Body(...)) -> Any:
        done = ctx.approvals.resolve(rid, bool(body.get("approve")), by=f"user:{body.get('by') or 'web'}")
        if not done:
            raise HTTPException(404, "no such pending request")
        return ok({"ok": True})

    # ---- artifacts -----------------------------------------------------------------------------------------------
    @app.get("/api/artifacts")
    def artifacts(kind: str | None = None) -> Any:
        return ok([m.brief() for m in ctx.artifacts.list(kind)][-200:])

    @app.get("/api/artifacts/{handle}")
    def artifact(handle: str, n: int = 20) -> Any:
        st = ctx.artifacts
        if not st.exists(handle):
            raise HTTPException(404, "unknown artifact")
        meta = {k: v for k, v in jsonable(st.meta(handle)).items() if k not in ("path", "columns")}
        return ok({"meta": meta, "preview": st.preview(handle, n), "lineage": st.lineage(handle)})

    @app.get("/api/artifacts/{handle}/data")
    def artifact_data(handle: str, limit: int = 5000, columns: str | None = None, where: str | None = None) -> Any:
        st = ctx.artifacts
        meta = st.meta(handle)
        if meta.format != "parquet":
            return ok(st.get_json(handle) if meta.format == "json" else {"text": st.get_text(handle)})
        df = st.get_frame(handle)
        if where:  # simple column=value filters joined by ';'
            for cond in where.split(";"):
                if "=" in cond:
                    k, v = cond.split("=", 1)
                    if k in df.columns:
                        df = df[df[k].astype(str) == v]
        if columns:
            df = df[[c for c in columns.split(",") if c in df.columns]]
        return ok({"columns": list(df.columns), "rows": df.head(limit).to_dict("records"), "total_rows": int(len(df))})

    @app.get("/api/artifacts/{handle}/download")
    def artifact_download(handle: str) -> Any:
        st = ctx.artifacts
        meta = st.meta(handle)
        if meta.format == "parquet":
            buf = io.StringIO()
            st.get_frame(handle).to_csv(buf, index=False)
            return Response(buf.getvalue(), media_type="text/csv", headers={"Content-Disposition": f"attachment; filename={handle}.csv"})
        return Response(st.get_bytes(handle), media_type="application/octet-stream")

    # ---- cases / partner portal / audit -----------------------------------------------------------------------
    @app.get("/api/cases")
    def cases(status: str = "active") -> Any:
        w = ctx.network.work
        return ok({"stats": w.stats(), "cases": [w.brief(c) | {"description": c.description, "thread": [m.model_dump() for m in c.thread],
                                                                 "history": c.history, "data": c.data} for c in w.list(status)]})

    @app.get("/api/partners/{pid}/cases")
    def partner_cases(pid: str) -> Any:
        return ok(ctx.network.work.partner_view(pid))

    @app.post("/api/partners/{pid}/cases/{cid}/messages")
    def partner_message(pid: str, cid: str, body: dict[str, Any] = Body(...)) -> Any:
        w = ctx.network.work
        c = w.get(cid)
        if c.partner != pid or not c.partner_visible:
            raise HTTPException(403, "case not shared with this partner")
        w.comment(cid, f"partner:{pid}", body["text"], "partner")
        return ok(w.partner_view(pid))

    @app.get("/api/audit")
    def audit(limit: int = 100, actor: str | None = None, action: str | None = None) -> Any:
        g = ctx.governance
        return ok({"verify": g.audit.verify(), "stats": g.audit.stats(), "records": g.audit.query(actor, action, limit=limit)})

    # ---- live events (SSE) ------------------------------------------------------------------------------------
    @app.get("/api/events")
    async def events(request: Request, replay: int = 50) -> Any:
        q: asyncio.Queue[str] = asyncio.Queue()
        hub.loop = asyncio.get_running_loop()
        hub.subs.add(q)

        async def gen() -> Any:
            try:
                for m in (hub.recent[-replay:] if replay > 0 else []):  # replay=0 means none ([-0:] would be all of it)
                    yield f"data: {m}\n\n"
                while True:
                    if await request.is_disconnected():
                        break
                    try:
                        m = await asyncio.wait_for(q.get(), timeout=15)
                        yield f"data: {m}\n\n"
                    except TimeoutError:
                        yield ": keep-alive\n\n"
            finally:
                hub.subs.discard(q)

        return StreamingResponse(gen(), media_type="text/event-stream", headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})

    # ---- web UI ---------------------------------------------------------------------------------------------------
    import plotly

    plotly_js = Path(plotly.__file__).resolve().parent / "package_data" / "plotly.min.js"

    @app.get("/static/plotly.min.js")
    def plotly_static() -> Any:
        return FileResponse(plotly_js, media_type="application/javascript")

    class _RevalidatedStatic(StaticFiles):
        """Static files that the browser must revalidate (ETag) before reuse, so a UI update shows at once."""

        async def get_response(self, path: str, scope: Any) -> Any:
            response = await super().get_response(path, scope)
            response.headers["Cache-Control"] = "no-cache"
            return response

    app.mount("/static", _RevalidatedStatic(directory=WEB), name="static")

    def versioned(m: re.Match[str]) -> str:
        f = WEB / m.group(2)
        return f'{m.group(1)}/static/{m.group(2)}?v={f.stat().st_mtime_ns:x}"' if f.is_file() else m.group(0)

    @app.get("/")
    def index() -> Any:
        # every script and stylesheet URL carries its file's modification time, so a browser never runs a stale copy
        # of one file next to a fresh copy of another after an update
        html = re.sub(r'((?:src|href)=")/static/([\w.-]+)"', versioned, (WEB / "index.html").read_text(encoding="utf-8"))
        return HTMLResponse(html, headers={"Cache-Control": "no-cache"})

    return app
