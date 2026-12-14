"""End-to-end demo: plan on real data (M5 Walmart or synthetic), then run the B2B execution layer on top of that plan.

Used by ``tsh demo``, ``POST /api/demo`` and the agent's ``run_demo`` tool.  Every step goes through the normal tool pipeline
(approvals, guardrails, audit, events), so the demo shows exactly what production runs would do.  Progress is emitted
as ``demo/step`` events: ``{"step", "status": "start"|"ok"|"error", "detail", "summary"}``.
"""

from __future__ import annotations

import time
from pathlib import Path
from typing import Any

import pandas as pd

DATASETS = {
    "m5": "M5 Walmart (real): 105 item×store weekly series, FOODS_3 in CA and TX stores, 2011–2016",
    "synthetic": "Synthetic retail: SKU×store×region weekly demand with injected production data issues",
}

STEPS = [
    ("data", "Get the demand history", "Locate (or download) the dataset and its item master / inventory positions."),
    ("plan", "Weekly planning run", "Data quality → auto-fix → demand classes → backtest → forecast → reconcile → inventory policy → exceptions."),
    ("partners", "Register trading partners", "Suppliers (X12 / EDIFACT), a contract manufacturer, customers and ourselves, with contract terms."),
    ("documents", "Ingest B2B documents", "POs, acknowledgements, ASNs, invoices, receipts, EPCIS serial events and customer orders; rules fire on each."),
    ("scorecards", "Supplier scorecards", "OTIF, fill rate and lead-time reliability measured from documents; measured lead times feed the plan."),
    ("drafts", "Draft purchase orders from the plan", "Orders = order-up-to − inventory position − open supply, validated against contracts and the plan."),
    ("promises", "Promise customer orders", "Available-to-promise from on-hand + inbound supply, by priority."),
    ("disruption", "What if a supplier slips 4 weeks?", "Project the impact on lost sales and build a costed mitigation plan."),
    ("tower", "Control tower", "One view of plan health, execution exceptions and open work."),
]


def _project_dir(h: Any) -> Path:
    return Path(h.ctx.state.get("project_dir") or Path.cwd())


def resolve_dataset(h: Any, dataset: str, progress: Any = None) -> dict[str, Any]:
    """Return playbook params for the chosen dataset (downloads M5 on first use)."""
    if dataset == "m5":
        d = _project_dir(h) / "data" / "m5"
        if not (d / "sales.parquet").exists():
            from tsharness.datasets.m5 import prepare_m5

            prepare_m5(d, progress=progress)
        return {"source": str(d / "sales.parquet"), "id_cols": ["state", "store", "item"], "time_col": "date", "target_col": "units",
                "freq": "W-FRI", "exog": ["price", "promo", "event", "snap_days"], "roles": {"price": "price", "promo": "promo"},
                "master_source": str(d / "items.csv"), "positions_source": str(d / "positions.csv"),
                "_items": "item", "_locations": "store", "_label": DATASETS["m5"]}
    if dataset == "synthetic":
        from tsharness.datasets.synthetic import generate_retail

        d = h.home / "demo" / "synthetic"
        if not (d / "retail_sales.parquet").exists():
            generate_retail(seed=11, n_weeks=130).save(d)
        return {"source": str(d / "retail_sales.parquet"), "id_cols": ["region", "store", "sku"], "time_col": "date", "target_col": "units",
                "freq": "W-SUN", "exog": ["price", "promo"], "roles": {"price": "price", "promo": "promo", "on_hand": "on_hand", "uom": "uom"},
                "master_source": str(d / "items.csv"), "_items": "sku", "_locations": "store", "_label": DATASETS["synthetic"]}
    raise ValueError(f"unknown dataset {dataset!r}; choose one of {sorted(DATASETS)}")


async def run_demo(h: Any, dataset: str = "m5", horizon: int = 8, n_windows: int = 2, network: bool = True,
                   agent: str = "demo") -> dict[str, Any]:
    ctx = h.ctx
    started = time.time()
    out: dict[str, Any] = {"dataset": dataset, "steps": []}

    def emit(step: str, status: str, detail: str = "", summary: dict[str, Any] | None = None) -> None:
        rec = {"step": step, "status": status, "detail": detail, "summary": summary or {}, "t": round(time.time() - started, 1)}
        if status != "start":
            out["steps"].append(rec)
        ctx.events.emit_nowait("demo/step", rec)

    async def call(name: str, **args: Any) -> dict[str, Any]:
        r = await ctx.tools.invoke(name, args, agent=agent)
        if r.is_error:
            raise RuntimeError(f"{name}: {r.summary.get('error') or r.summary}")
        return r.summary

    emit("data", "start", "locating dataset")
    params = resolve_dataset(h, dataset, progress=lambda m: emit("data", "start", str(m)))
    items_col, loc_col, label = params.pop("_items"), params.pop("_locations"), params.pop("_label")
    emit("data", "ok", label, {"source": params["source"]})

    emit("plan", "start", "weekly_forecast playbook")
    pb = await ctx.playbooks.run("weekly_forecast", {**params, "h": horizon, "n_windows": n_windows, "report": True}, agent=agent)
    if pb["status"] != "ok":
        emit("plan", "error", pb.get("error") or "failed")
        out["error"] = pb.get("error")
        return out
    r = pb["result"]
    out["plan"] = r
    out["plan_run_id"] = pb["run_id"]
    emit("plan", "ok", f"{pb['seconds']:.0f}s", {k: r.get(k) for k in ("dq_score_before", "dq_score_after", "coherence_gap_before",
                                                                       "coherence_gap_after", "forecast_total", "ensemble_vs_baseline")})
    ctx.playbooks.set_last_run({"run_id": pb["run_id"], "playbook": "weekly_forecast", "dataset": dataset, "label": label, "result": r})
    if not network:
        out["seconds"] = round(time.time() - started, 1)
        return out

    from tsharness.datasets.network import generate_network

    fc = ctx.artifacts.get_frame(r["forecast_handle"])
    start = pd.to_datetime(fc["ds"]).min().date()
    sales = pd.read_parquet(params["source"], columns=[items_col, loc_col])
    items = sorted(sales[items_col].astype(str).unique())
    locs = sorted(sales[loc_col].astype(str).unique())
    net_dir = h.home / "demo" / f"network_{dataset}"
    net = generate_network(items, locs, today=start, seed=3)
    paths = net.save(net_dir)
    out["network_truth"] = {k: (len(v) if isinstance(v, (list, dict)) else v) for k, v in net.truth.items()}

    emit("partners", "start")
    archived = ctx.network.reset()  # a re-run starts from a fresh network; the previous one is archived, not deleted
    out["network_archived_to"] = str(archived) if archived else None
    s = await call("register_partner", source=paths["partners"])
    emit("partners", "ok", f"{len(s.get('registered', []))} partners" + (" (previous network archived)" if archived else ""), s)

    emit("documents", "start")
    totals: dict[str, Any] = {"documents": 0, "by_type": {}, "formats": {}}
    for key in ("purchase_orders", "inbound", "receipts", "epcis", "customer_orders"):
        s = await call("ingest_documents", source=paths[key])
        for t, n in (s.get("documents") or {}).items():
            totals["by_type"][t] = totals["by_type"].get(t, 0) + int(n)
            totals["documents"] += int(n)
        for f, n in (s.get("formats") or {}).items():
            totals["formats"][f] = totals["formats"].get(f, 0) + n
    await ctx.events.drain()
    await call("match_invoices")  # idempotent: rules already matched new invoices; this covers re-runs over a stored network
    if ctx.has("rules"):
        totals["rule_runs"] = len(ctx.rules.log)
    totals["matches"] = pd.Series([m["decision"] for m in ctx.network.matches.values()]).value_counts().to_dict() if ctx.network.matches else {}
    emit("documents", "ok", f"{totals['documents']} documents", totals)

    emit("scorecards", "start")
    s = await call("partner_scorecards", master_handle=r["master_handle"]) if r.get("master_handle") else await call("partner_scorecards")
    out["scorecards"] = s
    emit("scorecards", "ok", f"{len(s.get('scorecards', []))} suppliers scored", {"items_updated": s.get("items_updated")})

    emit("drafts", "start")
    s = await call("draft_purchase_orders", policy_handle=r["policy_handle"], forecast_handle=r.get("reconciled_handle") or r["forecast_handle"],
                   issue_date=str(start))
    out["drafts"] = {k: s.get(k) for k in ("drafts", "value", "decisions", "open_supply_netted_units")}
    emit("drafts", "ok", f"{s.get('drafts')} draft POs", out["drafts"])

    emit("promises", "start")
    s = await call("promise_orders", policy_handle=r["policy_handle"], start=str(start))
    out["promises"] = {k: s.get(k) for k in ("orders", "status_counts", "fill_rate_on_request", "backorder_units")}
    emit("promises", "ok", f"{s.get('orders')} customer orders", out["promises"])

    emit("disruption", "start")
    s = await call("assess_disruption", disruption={"type": "supplier_delay", "partner": "SUP2", "delay_days": 28},
                   forecast_handle=r.get("reconciled_handle") or r["forecast_handle"], policy_handle=r["policy_handle"],
                   master_handle=r.get("master_handle"))
    out["disruption"] = {k: s.get(k) for k in ("series_impacted", "extra_short_units", "revenue_at_risk", "plan_recovers_units", "plan_cost", "case_id")}
    emit("disruption", "ok", f"{s.get('series_impacted')} series impacted", out["disruption"])

    emit("tower", "start")
    s = await call("control_tower")
    out["tower"] = s
    emit("tower", "ok", "ready", {})
    out["seconds"] = round(time.time() - started, 1)
    ctx.playbooks.set_last_run({**ctx.playbooks.last_run, "network": {k: out.get(k) for k in ("drafts", "promises", "disruption", "network_truth")}})
    return out
