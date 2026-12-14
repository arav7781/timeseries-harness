"""Analyst tools: anomaly detection, forecast-health monitoring and the exception queue (scan, list, ack, resolve)."""

from __future__ import annotations

from pathlib import Path
from typing import Any, Literal

import pandas as pd
from pydantic import BaseModel, Field

from tsharness.core.tools.definition import Risk, ToolResult, ToolRunContext, tool
from tsharness.exceptions.anomaly import ANOMALY_DESCRIPTIONS, detect_anomalies
from tsharness.exceptions.monitors import MONITOR_DESCRIPTIONS, monitor_forecasts, monitor_summary
from tsharness.exceptions.queue import KIND_DESCRIPTIONS, ExceptionQueue
from tsharness.kernel.context import Context
from tsharness.kernel.plugin import Plugin
from tsharness.tools._common import records, spec_of

DQ_SEVERITY = {"critical": "critical", "error": "high", "warning": "medium", "info": "low"}


class ExceptionsPlugin(Plugin):
    name = "exceptions"
    inject = ("tools", "artifacts")
    provides = ("exceptions",)
    description = "Exception management: anomalies, forecast bias/accuracy monitors, inventory risk -> persisted work queue."

    class Config(BaseModel):
        path: str | None = Field(default=None, description="Queue file (default <home>/exceptions.json)")
        tracking_signal_limit: float = 4.0
        wape_limit: float = 0.5
        anomaly_z: float = 5.0
        overstock_periods: float = 26.0

    def apply(self, ctx: Context, config: Config) -> None:
        store = ctx.artifacts
        path = Path(config.path) if config.path else Path(ctx.state.get("home", ".tsh")) / "exceptions.json"
        queue = ExceptionQueue(path, on_raise=lambda it: ctx.events.emit_nowait("exception/raised", it.model_dump()))
        ctx.provide("exceptions", queue)

        class AnomalyArgs(BaseModel):
            handle: str = Field(description="Dataset handle")
            z: float = Field(default=config.anomaly_z, description="Robust z threshold for spikes/dips")
            last_n: int | None = Field(default=13, description="Only report point anomalies in the last N periods (None = all)")

        @tool("detect_anomalies", risk=Risk.COMPUTE, concurrency_safe=True)
        def detect_anomalies_tool(args: AnomalyArgs, run: ToolRunContext) -> ToolResult:
            """Find unusual demand: spikes/dips vs the local pattern (promo weeks excluded), persistent level shifts and
            trend breaks in recent periods. Returns counts by kind and the strongest examples."""
            df = store.get_frame(args.handle)
            spec = spec_of(store, args.handle)
            an = detect_anomalies(df, z=args.z, promo_col=spec.role("promo"), last_n=args.last_n)
            meta = store.put_frame(an, "anomalies", parents=[args.handle], params={"z": args.z, "last_n": args.last_n},
                                   description="demand anomalies", session_id=run.session_id)
            return ToolResult(summary={"anomalies_handle": meta.id, "total": int(len(an)),
                                       "by_kind": {k: int(v) for k, v in an["kind"].value_counts().items()},
                                       "strongest": records(an.reindex(an["score"].abs().sort_values(ascending=False).index), 10),
                                       "kind_descriptions": ANOMALY_DESCRIPTIONS}, artifacts=[meta.id])

        class MonitorArgs(BaseModel):
            backtest_handle: str = Field(description="Backtest (bt_...) or any table with unique_id, ds, model, y, yhat")
            model: str = "Ensemble"

        @tool("monitor_forecasts", risk=Risk.COMPUTE, concurrency_safe=True)
        def monitor_forecasts_tool(args: MonitorArgs, run: ToolRunContext) -> ToolResult:
            """Forecast-health monitors per series: tracking signal (persistent bias), bias %, WAPE and 80% interval
            coverage, with flags for limit breaches."""
            cv = store.get_frame(args.backtest_handle)
            mon = monitor_forecasts(cv, args.model, config.tracking_signal_limit, config.wape_limit)
            meta = store.put_frame(mon, "table", parents=[args.backtest_handle], params={"monitor": args.model},
                                   description="forecast monitors", session_id=run.session_id)
            return ToolResult(summary={"monitor_handle": meta.id, **monitor_summary(mon), "descriptions": MONITOR_DESCRIPTIONS},
                              artifacts=[meta.id])

        class ScanArgs(BaseModel):
            policy_handle: str | None = Field(default=None, description="Inventory policy (inv_...) → stockout/reorder/overstock")
            monitor_handle: str | None = Field(default=None, description="Forecast monitors table → bias/accuracy exceptions")
            anomalies_handle: str | None = Field(default=None, description="Anomalies (an_...) → demand anomaly exceptions")
            issues_handle: str | None = Field(default=None, description="DQ issues (dq_...) → data-quality exceptions (warning+)")
            max_new: int = Field(default=200, ge=1, le=5000)

        @tool("scan_exceptions", risk=Risk.COMPUTE)
        def scan_exceptions(args: ScanArgs, run: ToolRunContext) -> ToolResult:
            """Turn analysis results into prioritized, de-duplicated exceptions in the planner work queue, each with
            severity, evidence handle and a suggested action."""
            raised: list[dict[str, Any]] = []

            def add(**kw: Any) -> None:
                if len(raised) >= args.max_new:
                    return
                it, new = queue.raise_(session_id=run.session_id, **kw)
                raised.append({"id": it.id, "kind": it.kind, "severity": it.severity, "unique_id": it.unique_id, "new": new})

            if args.policy_handle:
                pol = store.get_frame(args.policy_handle)
                for r in pol[pol["status"] != "ok"].itertuples():
                    if r.status == "stockout_risk":
                        add(kind="stockout_risk", severity="high", unique_id=r.unique_id,
                            title=f"{r.unique_id}: stock runs out {r.projected_stockout} (inside lead time)",
                            message=f"on hand {r.on_hand}, demand/period {r.mu_d}, lead time {r.lead_time}",
                            evidence=[args.policy_handle], metrics={"on_hand": r.on_hand, "mu_d": r.mu_d, "order": r.recommended_order},
                            suggested_action=f"expedite an order of {r.recommended_order:g} units (or rebalance from a nearby location)")
                    elif r.status == "reorder_now":
                        add(kind="reorder_now", severity="medium", unique_id=r.unique_id,
                            title=f"{r.unique_id}: inventory position {r.inventory_position} ≤ reorder point {r.reorder_point}",
                            evidence=[args.policy_handle], metrics={"order": r.recommended_order, "value": r.order_value},
                            suggested_action=f"place order for {r.recommended_order:g} units (value {r.order_value:g})")
                    elif r.status == "overstock":
                        add(kind="overstock", severity="low", unique_id=r.unique_id,
                            title=f"{r.unique_id}: {r.weeks_of_cover} periods of cover",
                            evidence=[args.policy_handle], metrics={"weeks_of_cover": r.weeks_of_cover},
                            suggested_action="pause replenishment; consider markdown or transfer")
            if args.monitor_handle:
                mon = store.get_frame(args.monitor_handle)
                for r in mon.itertuples():
                    flags = list(r.flags) if r.flags is not None else []
                    if "bias_under" in flags or "bias_over" in flags:
                        direction = "under" if r.tracking_signal > 0 else "over"
                        add(kind="forecast_bias", severity="high" if abs(r.tracking_signal) > 6 else "medium", unique_id=r.unique_id,
                            title=f"{r.unique_id}: persistent {direction}-forecasting (TS {r.tracking_signal})",
                            evidence=[args.monitor_handle], metrics={"tracking_signal": r.tracking_signal, "bias_pct": r.bias_pct},
                            suggested_action="review recent drivers (promo, distribution change); re-run model selection or apply an override")
                    if "accuracy_breach" in flags:
                        add(kind="accuracy_breach", severity="medium", unique_id=r.unique_id,
                            title=f"{r.unique_id}: WAPE {r.wape:.0%} above limit", evidence=[args.monitor_handle],
                            metrics={"wape": r.wape}, suggested_action="check data quality and demand class; consider a different model family")
                    if "interval_miscalibrated" in flags:
                        add(kind="interval_miscalibrated", severity="low", unique_id=r.unique_id,
                            title=f"{r.unique_id}: 80% interval covered only {r.coverage_80:.0%}", evidence=[args.monitor_handle],
                            suggested_action="safety stock may be too low; widen intervals (conformal) for this series")
            if args.anomalies_handle:
                an = store.get_frame(args.anomalies_handle)
                for uid, g in an.groupby("unique_id"):
                    top = g.reindex(g["score"].abs().sort_values(ascending=False).index).iloc[0]
                    sev = "medium" if top["kind"].startswith("level_shift") or top["kind"] == "possible_stockout" or abs(top["score"]) >= 8 else "low"
                    add(kind="demand_anomaly", severity=sev, unique_id=uid,
                        title=f"{uid}: {top['kind'].replace('_', ' ')} on {pd.Timestamp(top['ds']).date()} (score {top['score']})",
                        message=f"value {top['value']} vs expected {top['expected']}; {len(g)} anomaly signal(s)",
                        evidence=[args.anomalies_handle], metrics={"score": float(top["score"])},
                        suggested_action=("check shelf availability / store inventory records for these weeks; impute as censored demand"
                                          if top["kind"] == "possible_stockout" else
                                          "confirm cause (promo, outage, data error); if structural, shorten training window"))
            if args.issues_handle:
                rep = store.get_json(args.issues_handle)
                for iss in rep.get("issues", []):
                    if iss.get("severity") in ("warning", "error", "critical"):
                        add(kind="data_quality", severity=DQ_SEVERITY[iss["severity"]], unique_id=iss["code"],
                            title=f"{iss['code']}: {iss['message'][:140]}", evidence=[args.issues_handle],
                            metrics={"rows": iss.get("n_rows"), "series": iss.get("n_series")},
                            suggested_action=(iss.get("fix") or {}).get("action", "investigate source"))
            return ToolResult(summary={"raised": len(raised), "new": sum(r["new"] for r in raised),
                                       "updated": sum(not r["new"] for r in raised), "queue": queue.stats(),
                                       "top": [i.model_dump(include={"id", "kind", "severity", "unique_id", "title", "suggested_action"})
                                               for i in queue.list("active", limit=10)]})

        class ListArgs(BaseModel):
            status: Literal["open", "acknowledged", "resolved", "active", "all"] = "active"
            severity_min: Literal["info", "low", "medium", "high", "critical"] | None = None
            kind: str | None = None
            limit: int = Field(default=25, ge=1, le=500)

        @tool("list_exceptions", risk=Risk.READ, concurrency_safe=True)
        def list_exceptions(args: ListArgs, run: ToolRunContext) -> ToolResult:
            """List exceptions in the planner work queue, highest severity first."""
            items = queue.list(args.status, args.severity_min, args.kind, limit=args.limit)
            return ToolResult(summary={"stats": queue.stats(), "items": [
                i.model_dump(include={"id", "kind", "severity", "status", "unique_id", "title", "suggested_action", "owner", "occurrences"})
                for i in items], "kind_descriptions": KIND_DESCRIPTIONS})

        class UpdateArgs(BaseModel):
            id: str
            action: Literal["acknowledge", "resolve", "assign"]
            note: str = ""
            owner: str | None = None

        @tool("update_exception", risk=Risk.WRITE, tags=("queue",))
        def update_exception(args: UpdateArgs, run: ToolRunContext) -> ToolResult:
            """Acknowledge, resolve or assign an exception (recorded in its history)."""
            if args.action == "acknowledge":
                it = queue.ack(args.id, by=run.agent or "agent", note=args.note)
            elif args.action == "resolve":
                it = queue.resolve(args.id, by=run.agent or "agent", note=args.note)
            else:
                it = queue.assign(args.id, args.owner or "unassigned")
            return ToolResult(summary=it.model_dump(include={"id", "status", "owner", "kind", "unique_id"}))

        for t in (detect_anomalies_tool, monitor_forecasts_tool, scan_exceptions, list_exceptions, update_exception):
            ctx.track(ctx.tools.register(t))
