"""Assistant tools for the single-agent UI.

``present`` lets the agent put a visual in the conversation (forecast fan chart, leaderboard, data-quality issues,
reconciliation before/after, inventory status, invoice holds, draft POs, supplier scorecards, cases, ...). It returns
the key numbers too, so the agent can quote them and the numeric verifier can trace them. ``run_demo`` sets up the
end-to-end demo; ``list_datasets`` tells the agent which data it can use (demo sets and files the user uploaded).
"""

from __future__ import annotations

from pathlib import Path
from typing import Any, Literal

import pandas as pd
from pydantic import BaseModel, Field

from tsharness.core.tools.definition import Risk, ToolResult, ToolRunContext, tool
from tsharness.kernel.context import Context
from tsharness.kernel.plugin import Plugin
from tsharness.tools._common import records

TOTAL_LABELS = {"total", "all", "__total__", "grand total"}


def mixes_levels(data: pd.DataFrame, keys: list[str]) -> bool:
    """True when a category column holds a node next to its own parent or a total row (``Total``, ``CA``, ``CA/CA_1``)."""
    for k in keys:
        if k not in data.columns:
            continue
        vals = {str(v).strip() for v in data[k].dropna().unique()}
        if len(vals) < 2:
            continue
        if any(v.lower() in TOTAL_LABELS for v in vals):
            return True
        for sep in ("/", "|", " > ", "::"):
            for v in vals:
                parts = v.split(sep)
                if any(sep.join(parts[:i]) in vals for i in range(1, len(parts))):
                    return True
    return False

VIEWS = {
    "plan_summary": "Headline numbers of the current plan: data quality, forecast accuracy vs baseline, coherence, orders, service level, exceptions.",
    "forecast": "Forecast fan chart for one series: actuals, backtest, forecast and its 80% interval, plus its inventory policy.",
    "model_leaderboard": "Backtest leaderboard: every model's error (MASE, WAPE, bias, interval coverage) and the ensemble vs the baseline.",
    "data_quality": "Data-quality issues found before modelling, which were auto-fixed, and the score before → after.",
    "reconciliation": "Hierarchy totals before vs after reconciliation and the largest parent-vs-children gaps.",
    "inventory": "Inventory status per item-location (stockout risk, reorder now, overstock) with safety stock, reorder point and order.",
    "service_level": "Simulated service level per series vs the target (Monte Carlo check of the inventory policy).",
    "exceptions": "Open planning exceptions, most severe first, with suggested actions.",
    "invoices": "Three-way match results: invoices to pay, on hold (and why), or awaiting goods receipt.",
    "purchase_orders": "Draft purchase orders created from the plan, with their contract / plan checks.",
    "suppliers": "Supplier scorecards measured from documents: OTIF, on time, in full, lead time vs contract, score and tier.",
    "cases": "Active work cases (invoice holds, suspect product, disruptions, shortages) with priority and SLA.",
    "customer_orders": "Customer orders and how they were promised from available-to-promise.",
}


class AssistantPlugin(Plugin):
    name = "assistant"
    inject = ("tools", "artifacts", "playbooks")
    optional = ("network", "exceptions")
    description = "Single-agent UI helpers: present (inline visuals with quotable numbers), run_demo, list_datasets."

    def apply(self, ctx: Context, config: Any) -> None:
        store = ctx.artifacts

        def plan() -> dict[str, Any]:
            lr = ctx.playbooks.last_run
            if not lr:
                raise ValueError("there is no plan yet: run the weekly_forecast playbook (or run_demo) first")
            return lr["result"]

        def frame(h: str | None) -> pd.DataFrame | None:
            return store.get_frame(h) if h and store.exists(h) else None

        def js(h: str | None) -> Any:
            return store.get_json(h) if h and store.exists(h) else None

        class PresentArgs(BaseModel):
            view: Literal["plan_summary", "forecast", "model_leaderboard", "data_quality", "reconciliation", "inventory", "service_level",
                          "exceptions", "invoices", "purchase_orders", "suppliers", "cases", "customer_orders"] = Field(
                description="; ".join(f"{k}: {v}" for k, v in VIEWS.items()))
            series: str | None = Field(default=None, description="For view=forecast: the series unique_id, e.g. 'CA/CA_1/FOODS_3_090' (default: most urgent)")
            status: str | None = Field(default=None, description="Optional filter, e.g. inventory status 'stockout_risk', invoice decision 'hold'")
            limit: int = Field(default=10, ge=1, le=50)

        @tool("present", risk=Risk.READ, concurrency_safe=True)
        def present(args: PresentArgs, run: ToolRunContext) -> ToolResult:
            """Show the user a chart or table in the conversation and get its key numbers. Use it whenever a picture helps
            explain an answer (the UI draws it; you then explain it in words). Views: plan_summary, forecast (one series),
            model_leaderboard, data_quality, reconciliation, inventory, service_level, exceptions, invoices, purchase_orders,
            suppliers, cases, customer_orders."""
            v, n = args.view, args.limit
            out: dict[str, Any] = {"view": v, "caption": VIEWS[v]}
            if v in ("plan_summary", "forecast", "model_leaderboard", "data_quality", "reconciliation", "inventory", "service_level"):
                r = plan()
                lr = ctx.playbooks.last_run or {}
                out["plan"] = {"run_id": lr.get("run_id"), "dataset": lr.get("label") or lr.get("dataset")}
            if v == "plan_summary":
                out.update({k: r.get(k) for k in ("dq_score_before", "dq_score_after", "ensemble_vs_baseline", "forecast_total", "horizon",
                                                  "coherence_gap_before", "coherence_gap_after", "inventory", "service_level_check", "exceptions")})
            elif v == "forecast":
                pol = frame(r["policy_handle"])
                uid = args.series
                if not uid:
                    order = {"stockout_risk": 0, "reorder_now": 1}
                    uid = pol.assign(o=pol["status"].map(order).fillna(9)).sort_values(["o", "order_value"], ascending=[True, False]).iloc[0]["unique_id"]
                from tsharness.tools._common import bottom_forecast

                # the forecast the plan acts on: reconciled when reconciliation ran, else the ensemble
                fc = bottom_forecast(ctx.artifacts, r.get("reconciled_handle") or r["forecast_handle"])
                fc = fc[fc["unique_id"] == uid]
                if fc.empty:
                    raise ValueError(f"unknown series {uid!r}; series look like {pol['unique_id'].iloc[0]!r}")
                hist = frame(r["clean_dataset_handle"])
                hist = hist[hist["unique_id"] == uid].sort_values("ds")
                cl = frame(r.get("classification_handle"))
                p = pol[pol["unique_id"] == uid]
                out.update({"series": uid, "demand_class": cl[cl["unique_id"] == uid]["demand_class"].iloc[0] if cl is not None and (cl["unique_id"] == uid).any() else None,
                            "last_4_actuals": [round(float(x), 1) for x in hist["y"].tail(4)],
                            "forecast": records(fc.sort_values("ds")[["ds", "yhat", "q10", "q90"]].round({"yhat": 1, "q10": 1, "q90": 1}), 52),
                            "forecast_total": round(float(fc["yhat"].sum()), 1),
                            "policy": records(p[["status", "on_hand", "safety_stock", "reorder_point", "recommended_order", "order_value", "projected_stockout"]], 1)[0] if len(p) else None})
            elif v == "model_leaderboard":
                lb = js(r.get("leaderboard_handle")) or {}
                cols = ["rank", "model", "mase", "wape", "bias", "coverage"]
                out.update({"baseline": lb.get("baseline"), "ensemble_vs_baseline": r.get("ensemble_vs_baseline"),
                            "models": [{k: x.get(k) for k in cols} for x in (lb.get("leaderboard_all_windows") or [])[:n]],
                            "holdout": [{k: x.get(k) for k in cols} for x in (lb.get("leaderboard_holdout") or [])[:5]],
                            "metrics": {k: lb.get("metric_descriptions", {}).get(k) for k in ("mase", "wape", "bias", "coverage")}})
            elif v == "data_quality":
                b, a = js(r.get("issues_handle")) or {}, js(r.get("issues_after_handle")) or {}
                out.update({"score_before": (b.get("scorecard") or {}).get("score"), "score_after": (a.get("scorecard") or {}).get("score"),
                            "issues_before": len(b.get("issues") or []), "issues_after": len(a.get("issues") or []),
                            "issues": [{"severity": i["severity"], "family": i["family"], "code": i["code"], "message": i["message"],
                                        "series": len(i.get("affected_series") or []) or i.get("n_series"), "fix": (i.get("fix") or {}).get("action"),
                                        "auto_fixed": bool((i.get("fix") or {}).get("auto"))} for i in (b.get("issues") or [])[:n]]})
            elif v == "reconciliation":
                rep = js(r.get("reconciliation_report_handle")) or {}
                before = (rep.get("coherence_before") or {}).get("parents") or []
                out.update({"method": rep.get("method"), "method_description": rep.get("description"), "levels": rep.get("levels"),
                            "gap_before": r.get("coherence_gap_before"), "gap_after": r.get("coherence_gap_after"),
                            "totals_by_level": rep.get("totals_by_level"),
                            "largest_gaps_before": sorted(before, key=lambda x: -abs(x.get("gap") or 0))[:n]})
            elif v == "inventory":
                pol = frame(r["policy_handle"])
                if args.status:
                    pol = pol[pol["status"] == args.status]
                order = {"stockout_risk": 0, "reorder_now": 1, "overstock": 2, "ok": 3}
                pol = pol.assign(o=pol["status"].map(order).fillna(9)).sort_values(["o", "order_value"], ascending=[True, False])
                out.update({"summary": r.get("inventory"), "rows": records(pol[["unique_id", "status", "on_hand", "on_order", "safety_stock", "reorder_point",
                                                                                "order_up_to", "recommended_order", "order_value", "weeks_of_cover",
                                                                                "projected_stockout"]], n), "matching_rows": int(len(pol))})
            elif v == "service_level":
                sim = frame(r.get("simulation_handle"))
                out.update({"check": r.get("service_level_check"),
                            "worst": records(sim.sort_values("achieved_cycle_service_level")[["unique_id", "target", "achieved_cycle_service_level", "gap_pp"]], 5) if sim is not None else []})
            elif v == "exceptions":
                if not ctx.has("exceptions"):
                    raise ValueError("exceptions plugin not loaded")
                q = ctx.exceptions
                items = q.list(status="open")
                if args.status:
                    items = [i for i in items if i.kind == args.status or i.severity == args.status]
                out.update({"stats": q.stats(), "items": [{"id": i.id, "severity": i.severity, "kind": i.kind, "series": i.unique_id, "title": i.title,
                                                           "suggested_action": i.suggested_action} for i in items[:n]]})
            elif v in ("invoices", "purchase_orders", "suppliers", "cases", "customer_orders"):
                if not ctx.has("network"):
                    raise ValueError("network plugin not loaded")
                net = ctx.network
                if v == "invoices":
                    ms = sorted(net.matches.values(), key=lambda m: (m["decision"] != "hold", -m["amount_at_risk"]))
                    if args.status:
                        ms = [m for m in ms if m["decision"] == args.status]
                    counts: dict[str, int] = {}
                    for m in net.matches.values():
                        counts[m["decision"]] = counts.get(m["decision"], 0) + 1
                    out.update({"by_decision": counts, "amount_at_risk": round(sum(m["amount_at_risk"] for m in net.matches.values()), 2),
                                "invoices": [{"invoice": m["invoice"], "supplier": m["supplier"], "po": m["po"], "amount": m["amount"], "decision": m["decision"],
                                              "amount_at_risk": m["amount_at_risk"], "why": sorted({f["code"] for f in m["findings"] if f["severity"] == "error"})}
                                             for m in ms[:n]]})
                elif v == "purchase_orders":
                    docs = [d for d in net.store.find("purchase_order") if d.status in ("draft", "validated", "needs_review", "rejected_by_checks", "approved", "sent")]
                    if args.status:
                        docs = [d for d in docs if d.status == args.status]
                    out.update({"count": len(docs), "value": round(sum(d.value for d in docs), 2),
                                "by_status": pd.Series([d.status for d in docs]).value_counts().to_dict() if docs else {},
                                "pos": [{"doc_id": d.doc_id, "po": d.number, "supplier": d.receiver, "lines": len(d.lines), "value": round(d.value, 2), "status": d.status,
                                         "checks": (net.validations.get(d.doc_id) or {}).get("decision"),
                                         "findings": sorted({f["code"] for f in (net.validations.get(d.doc_id) or {}).get("findings", [])})} for d in docs[:n]]})
                elif v == "suppliers":
                    from tsharness.network.scorecard import partner_scorecards

                    sc = partner_scorecards(net.store, net.registry, list(net.matches.values()))
                    sc = sc[sc["pos"] > 0] if "pos" in sc.columns else sc
                    keep = [c for c in ("partner", "name", "score", "tier", "otif", "on_time", "in_full", "ack_rate", "lead_time_mean_days",
                                        "lead_time_std_days", "contract_lead_time_days", "invoice_first_pass") if c in sc.columns]
                    out.update({"suppliers": records(sc[keep], n)})
                elif v == "cases":
                    cs = net.work.list("active")
                    if args.status:
                        cs = [c for c in cs if args.status in (c.type, c.priority, c.status)]
                    out.update({"stats": net.work.stats(), "cases": [net.work.brief(c) for c in cs[:n]]})
                else:
                    orders = net.store.find("customer_order")
                    out.update({"orders": [d.brief() for d in orders[:n]],
                                "acks": [d.brief() for d in net.store.find("po_ack") if d.sender == net.buyer_id][:n]})
            return ToolResult(summary=out)

        class DemoArgs(BaseModel):
            dataset: Literal["m5", "synthetic"] = Field(default="m5", description="m5 = real Walmart M5 weekly subset; synthetic = generated retail data with injected issues")
            horizon: int = Field(default=8, ge=1, le=52)
            network: bool = Field(default=True, description="Also load the trading network (partners, EDI documents) on top of the plan")

        @tool("run_demo", risk=Risk.COMPUTE, timeout_s=3600)
        async def run_demo_tool(args: DemoArgs, run: ToolRunContext) -> ToolResult:
            """Set up the end-to-end demo: run the weekly planning playbook on a demo dataset, then load a realistic trading
            network on top of it (partners, X12/EDIFACT/EPCIS documents, receipts, customer orders), match invoices, score
            suppliers, draft POs from the plan, promise customer orders and assess a supplier delay. About a minute on M5.
            Re-running starts a fresh trading network (the previous one is archived, not deleted)."""
            from tsharness.demo import run_demo

            h = ctx.get("harness") if ctx.has("harness") else None
            out = await run_demo(h, args.dataset, horizon=args.horizon, network=args.network, agent=run.agent or "agent")
            if out.get("error"):
                return ToolResult(summary={"error": out["error"], "steps": out["steps"]}, is_error=True)
            r = out.get("plan") or {}
            return ToolResult(summary={
                "dataset": args.dataset, "seconds": out.get("seconds"), "steps": [{k: s[k] for k in ("step", "status", "detail")} for s in out["steps"]],
                "plan": {k: r.get(k) for k in ("dq_score_before", "dq_score_after", "ensemble_vs_baseline", "forecast_total", "horizon",
                                                "coherence_gap_before", "coherence_gap_after", "inventory", "service_level_check", "exceptions")},
                "drafts": out.get("drafts"), "promises": out.get("promises"), "disruption": out.get("disruption")},
                artifacts=[v for k, v in r.items() if k.endswith("_handle") and isinstance(v, str)])

        @tool("list_datasets", risk=Risk.READ, concurrency_safe=True)
        def list_datasets(args: BaseModel, run: ToolRunContext) -> ToolResult:
            """List data you can work with: built-in demo datasets and files the user uploaded in the chat (with their
            columns), so you can call load_dataset / run_playbook with the right source and column mapping."""
            from tsharness.demo import DATASETS

            home = Path(ctx.state["home"])
            ups = []
            up_dir = home / "uploads"
            if up_dir.exists():
                for p in sorted(up_dir.iterdir()):
                    if not p.is_file():
                        continue
                    cols: list[str] = []
                    try:
                        if p.suffix == ".parquet":
                            cols = list(pd.read_parquet(p).columns)
                        elif p.suffix in (".csv", ".txt"):
                            cols = list(pd.read_csv(p, nrows=5).columns)
                    except Exception:  # noqa: BLE001 - not tabular (EDI, EPCIS ...)
                        pass
                    ups.append({"path": str(p), "name": p.name, "bytes": p.stat().st_size, "columns": cols})
            m5 = Path(ctx.state.get("project_dir", ".")) / "data" / "m5" / "sales.parquet"
            return ToolResult(summary={
                "demo_datasets": DATASETS, "m5_ready": m5.exists(), "m5_path": str(m5),
                "m5_mapping": {"id_cols": ["state", "store", "item"], "time_col": "date", "target_col": "units", "freq": "W-FRI",
                               "exog": ["price", "promo", "event", "snap_days"], "master_source": str(m5.parent / "items.csv"),
                               "positions_source": str(m5.parent / "positions.csv")},
                "uploads": ups,
                "hint": "Tabular uploads: run_playbook(weekly_forecast) with source=<path> and the id/time/target columns. "
                        "EDI / EPCIS / receipt files: ingest_documents(source=<path>)."})

        # ---- any chart, computed from harness data (never from numbers the model typed) -------------------------
        PLAN_SOURCES = {"forecast": "forecast_handle", "reconciled": "reconciled_handle", "policy": "policy_handle", "dataset": "clean_dataset_handle",
                        "raw": "dataset_handle", "backtest": "backtest_handle", "simulation": "simulation_handle", "classification": "classification_handle",
                        "anomalies": "anomalies_handle", "monitor": "monitor_handle", "master": "master_handle", "positions": "positions_handle"}

        def load_source(src: str) -> pd.DataFrame:
            if src.startswith("plan:"):
                key = src.split(":", 1)[1]
                if key not in PLAN_SOURCES:
                    raise ValueError(f"unknown plan source {key!r}; use one of {sorted(PLAN_SOURCES)}")
                h = plan().get(PLAN_SOURCES[key])
                if not h:
                    raise ValueError(f"the current plan has no {key}")
                df = store.get_frame(h)
                if key == "forecast" and "is_ensemble" in df.columns:
                    df = df[df["is_ensemble"].astype(bool)]
                return df
            if src.startswith(("documents:", "lines:")) and ctx.has("network"):
                return ctx.network.store.lines_frame(src.split(":", 1)[1] or None)
            if src == "invoices" and ctx.has("network"):
                return pd.DataFrame([{k: m[k] for k in ("invoice", "supplier", "po", "amount", "decision", "amount_at_risk")} for m in ctx.network.matches.values()])
            if src == "scorecards" and ctx.has("network"):
                from tsharness.network.scorecard import partner_scorecards

                return partner_scorecards(ctx.network.store, ctx.network.registry, list(ctx.network.matches.values()))
            if src == "exceptions" and ctx.has("exceptions"):
                return pd.DataFrame([i.model_dump(exclude={"history", "metrics", "evidence"}) for i in ctx.exceptions.list(status=None)])
            if src == "cases" and ctx.has("network"):
                return pd.DataFrame([ctx.network.work.brief(c) for c in ctx.network.work.list(None)])
            if store.exists(src):
                if store.meta(src).format != "parquet":
                    raise ValueError(f"{src} is not a table")
                return store.get_frame(src)
            raise ValueError(f"unknown source {src!r}: give an artifact handle (fc_..., inv_..., scenario/table handles) or plan:<{'|'.join(PLAN_SOURCES)}>, "
                             "documents:<type>, invoices, scorecards, exceptions, cases")

        class VizArgs(BaseModel):
            source: str = Field(description="Data: an artifact handle (e.g. a scenario or table handle from a tool), plan:<forecast|reconciled|policy|"
                                            "dataset|raw|backtest|simulation|classification|anomalies|monitor|master|positions>, documents:<purchase_order|"
                                            "invoice|asn|receipt|customer_order>, invoices, scorecards, exceptions or cases")
            chart: Literal["line", "bar", "hbar", "stacked_bar", "scatter", "area", "histogram", "box", "heatmap", "pie", "table", "surface", "scatter3d"] = Field(
                default="line", description="3D options: 'surface' draws y[0] as height over an x × color grid (e.g. x=ds, color=store_id, "
                                            "y=y: demand by week and store); 'scatter3d' plots x, y[0], y[1] on three axes, color splits groups")
            x: str | None = Field(default=None, description="Column for the x axis / categories (e.g. ds, item, store, status, supplier)")
            y: list[str] | str | None = Field(default=None, description="Value column(s), e.g. y, yhat, order_value, safety_stock")
            color: str | None = Field(default=None, description="Column to split into series (keep it to ≤ 8 groups)")
            agg: Literal["sum", "mean", "median", "count", "max", "min"] | None = Field(
                default="sum", description="Aggregation when grouping by x/color (tables too); null for raw rows in a table or scatter")
            filter: dict[str, Any] = Field(default_factory=dict, description="Column → value or list of values, e.g. {'state': 'CA'}; prefix match with '*' e.g. {'unique_id': 'CA/CA_1/*'}")
            top_n: int | None = Field(default=None, description="Keep only the top N categories / groups by value")
            last_n_periods: int | None = Field(default=None, description="For time series: keep only the last N distinct x values")
            title: str
            caption: str = Field(default="", description="One sentence telling the user what the chart shows and why it matters")

        @tool("visualize", risk=Risk.READ, concurrency_safe=True)
        def visualize(args: VizArgs, run: ToolRunContext) -> ToolResult:
            """Draw any chart or table in the conversation from harness data (forecasts, actuals, inventory policy, backtests,
            scenarios, documents, invoices, supplier scorecards, exceptions, cases). The data is computed here from the
            source, never typed by you; the result includes the plotted numbers so you can quote them."""
            df = load_source(args.source).copy()
            for col, val in (args.filter or {}).items():
                if col not in df.columns:
                    raise ValueError(f"filter column {col!r} not in {list(df.columns)[:30]}")
                vals = val if isinstance(val, list) else [val]
                s = df[col].astype(str)
                mask = pd.Series(False, index=df.index)
                for x in vals:
                    xs = str(x)
                    mask |= s.str.startswith(xs[:-1]) if xs.endswith("*") else (s == xs)
                df = df[mask]
            ys = [args.y] if isinstance(args.y, str) else list(args.y or [])
            for c in [args.x, args.color, *ys]:
                if c and c not in df.columns:
                    raise ValueError(f"column {c!r} not in source; columns: {list(df.columns)[:40]}")
            if df.empty:
                raise ValueError("no rows after filtering")
            if args.chart == "table":
                keys = [c for c in (args.x, args.color) if c]
                if keys and ys and args.agg and all(pd.api.types.is_numeric_dtype(df[y]) for y in ys):
                    # "safety stock by status": one row per group, like the charts
                    data = (df.groupby(keys, dropna=False).size().reset_index(name="count") if args.agg == "count"
                            else df.groupby(keys, dropna=False)[ys].agg(args.agg).reset_index())
                    ys = ["count"] if args.agg == "count" else ys
                    data = data.sort_values(ys[0], ascending=False)
                else:
                    data = df[[c for c in [args.x, args.color, *ys] if c] or list(df.columns)[:12]]
                if ys and args.top_n:
                    data = data.sort_values(ys[0], ascending=False).head(args.top_n)
            elif args.chart in ("histogram", "box"):
                if not ys:
                    raise ValueError("give y for histogram/box")
                cols = [c for c in [args.x, args.color, *ys] if c]
                data = df[cols].dropna()
            elif args.chart in ("scatter", "scatter3d") and not args.agg:
                if args.chart == "scatter3d" and len(ys) < 2:
                    raise ValueError("scatter3d needs x and two y columns (x, y[0], y[1] are the three axes)")
                data = df[[c for c in [args.x, args.color, *ys] if c]].dropna()
            else:
                keys = [c for c in (args.x, args.color) if c]
                if not keys:
                    raise ValueError("give x (and optionally color) to group by")
                if args.chart == "surface" and not (args.x and args.color):
                    raise ValueError("surface needs x and color (the two grid axes) and y (the height)")
                if args.chart == "scatter3d" and len(ys) < 2:
                    raise ValueError("scatter3d needs x and two y columns (x, y[0], y[1] are the three axes)")
                if args.agg == "count" or not ys:
                    data = df.groupby(keys, dropna=False).size().reset_index(name="count")
                    ys = ["count"]
                else:
                    data = df.groupby(keys, dropna=False)[ys].agg(args.agg or "sum").reset_index()
                if args.top_n:
                    cat = args.color if args.chart in ("line", "area", "surface") and args.color else args.x
                    top = data.groupby(cat)[ys[0]].sum().sort_values(ascending=False).head(args.top_n).index
                    data = data[data[cat].isin(top)]
            if args.x and args.last_n_periods:
                xs = sorted(data[args.x].unique())[-args.last_n_periods:]
                data = data[data[args.x].isin(xs)]
            if args.x and args.x in data.columns and args.chart not in ("bar", "hbar", "stacked_bar", "pie", "table"):
                data = data.sort_values(args.x)
            elif ys and args.chart in ("bar", "hbar", "stacked_bar", "pie") and not args.color:
                data = data.sort_values(ys[0], ascending=False)
            limit = 60 if args.chart == "surface" else 12  # a surface's color is a grid axis, not a legend
            if args.color and data[args.color].nunique() > limit:
                raise ValueError(f"{args.color} has {data[args.color].nunique()} groups; filter or use top_n (≤ {8 if limit == 12 else limit} reads best)")
            if args.chart != "table":
                cats = data[args.x].nunique() if args.x and args.x in data.columns else len(data)
                series = data[args.color].nunique() if args.color and args.color in data.columns else 1
                if len(data) <= 1 or (cats <= 1 and series <= 1):
                    # e.g. every item has the same status: a single full-width bar tells the reader nothing
                    only = ", ".join(f"{c} = {data[c].iloc[0]}" for c in (args.x, args.color) if c and c in data.columns and len(data))
                    raise ValueError(f"only one value to plot ({only or 'a single row'}): a one-bar chart says nothing. State that number in "
                                     "the answer instead, or chart a dimension with several values (another x, a color split or a time axis).")
            if len(data) > 3000:
                data = data.tail(3000)
            stats = {y: {"total": round(float(data[y].sum()), 2), "mean": round(float(data[y].mean()), 2), "max": round(float(data[y].max()), 2),
                         "min": round(float(data[y].min()), 2)} for y in ys if y in data.columns and pd.api.types.is_numeric_dtype(data[y])}
            if mixes_levels(data, [c for c in (args.x, args.color) if c]):
                # Total, CA and CA/CA_1 on one chart: their sum counts the same units several times, so it is not a total
                for st in stats.values():
                    st.pop("total", None)
                stats_note = "points span hierarchy levels (a parent and its children), so they have no meaningful sum"
            else:
                stats_note = None
            return ToolResult(summary={"view": "chart", "chart": args.chart, "title": args.title, "caption": args.caption, "x": args.x, "y": ys,
                                       "color": args.color, "agg": args.agg, "source": args.source, "rows": int(len(data)), "stats": stats,
                                       **({"stats_note": stats_note} if stats_note else {}),
                                       "data": records(data.round({c: 3 for c in data.select_dtypes("number").columns}), 3000)})

        class Node(BaseModel):
            id: str
            label: str | None = None
            kind: str | None = Field(default=None, description="Optional group/type used for colour, e.g. supplier, us, customer, step, data, decision")

        class Edge(BaseModel):
            source: str = Field(alias="from")
            target: str = Field(alias="to")
            label: str | None = None
            model_config = {"populate_by_name": True}

        class DiagramArgs(BaseModel):
            title: str
            nodes: list[Node] = Field(description="Boxes (≤ 40), listed upstream first (e.g. suppliers, then us, then customers): "
                                                  "in two-way links the node listed first is drawn on the left / top. "
                                                  "Use '\\n' in a label for a second, smaller line.")
            edges: list[Edge] = Field(description="Arrows between node ids, e.g. {'from': 'SUP1', 'to': 'BUYER', 'label': 'X12 856'}. "
                                                  "A pair of opposite edges is drawn as one two-way connector with a label per "
                                                  "direction. Keep labels short (≤ 40 characters).")
            direction: Literal["LR", "TB"] = "LR"
            caption: str = ""

        @tool("draw_diagram", risk=Risk.READ, concurrency_safe=True)
        def draw_diagram(args: DiagramArgs, run: ToolRunContext) -> ToolResult:
            """Draw a diagram in the conversation: process flows (how the weekly plan runs, how an invoice is matched),
            supply-network maps (suppliers → us → customers, with document flows), decision trees, data lineage, system
            architecture. Build nodes/edges from what tools told you; the UI lays it out."""
            ids = {n.id for n in args.nodes}
            bad = [e for e in args.edges if e.source not in ids or e.target not in ids]
            if bad:
                raise ValueError(f"edges refer to unknown nodes: {[(e.source, e.target) for e in bad][:5]}")
            if len(args.nodes) > 60:
                raise ValueError("too many nodes (max 60): group them")
            return ToolResult(summary={"view": "diagram", "title": args.title, "caption": args.caption, "direction": args.direction,
                                       "nodes": [n.model_dump() for n in args.nodes],
                                       "edges": [{"from": e.source, "to": e.target, "label": e.label} for e in args.edges]})

        for t in (present, run_demo_tool, list_datasets, visualize, draw_diagram):
            ctx.track(ctx.tools.register(t))
