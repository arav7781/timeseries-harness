"""Built-in playbooks: weekly_forecast (end-to-end planning run) and medallion_refresh (bronze → silver → plan → gold)."""

from __future__ import annotations

from typing import Any

from pydantic import BaseModel, Field

from tsharness.playbooks.base import Playbook, PlaybookRun


class WeeklyParams(BaseModel):
    source: str | None = Field(default=None, description="Data source (file/URI/connector:/lake:silver/...)")
    dataset_handle: str | None = Field(default=None, description="Use an already-loaded dataset instead of source")
    id_cols: list[str] | None = None
    time_col: str | None = None
    target_col: str | None = None
    freq: str | None = None
    exog: list[str] | None = None
    roles: dict[str, str] | None = None
    master_source: str | None = Field(default=None, description="Item master (lead times, costs, MOQ, pack sizes)")
    positions_source: str | None = Field(default=None, description="On-hand / on-order positions")
    h: int = 12
    n_windows: int = 3
    service_level: float = 0.95
    reconcile_method: str = "mint_shrink"
    publish_gold: bool = Field(default=False, description="Publish outputs to the lakehouse gold layer (needs approval)")
    run_id: str | None = None
    report: bool = True


async def weekly_forecast(run: PlaybookRun, p: WeeklyParams) -> dict[str, Any]:
    out: dict[str, Any] = {}
    if p.dataset_handle:
        ds = {"handle": p.dataset_handle}
    else:
        if not p.source:
            raise ValueError("give source or dataset_handle")
        ds = await run.call("load_dataset", "load and map the demand history", source=p.source, id_cols=p.id_cols,
                            time_col=p.time_col, target_col=p.target_col, freq=p.freq, exog=p.exog, roles=p.roles)
    master = (await run.call("load_table", "item master for lead times / costs / pack sizes", source=p.master_source))["handle"] \
        if p.master_source else None
    positions = (await run.call("load_table", "current inventory positions", source=p.positions_source))["handle"] \
        if p.positions_source else None
    dq = await run.call("dq_check", "find production data issues before modelling", handle=ds["handle"], master_handle=master)
    fx = await run.call("dq_autofix", "apply safe fixes (new dataset version, lineage kept)", handle=ds["handle"],
                        issues_handle=dq["issues_handle"], master_handle=master)
    dq2 = await run.call("dq_check", "re-score the cleaned data", handle=fx["handle"], master_handle=master)
    clean = fx["handle"]
    cl = await run.call("classify_demand", "route each series to suitable model families", handle=clean)
    bt = await run.call("backtest_models", "rolling-origin backtest + honest ensemble weights", handle=clean, h=p.h, n_windows=p.n_windows)
    fc = await run.call("forecast", "production forecast with calibrated intervals", handle=clean, h=p.h,
                        leaderboard_handle=bt["leaderboard_handle"])
    final_fc = fc["forecast_handle"]
    rec = await run.call("reconcile_forecast", "make every hierarchy level add up", optional=True, dataset_handle=clean,
                         forecast_handle=final_fc, method=p.reconcile_method)
    if rec.get("reconciled_handle"):
        final_fc = rec["reconciled_handle"]
    pol = await run.call("compute_inventory_policy", "safety stock, reorder points and orders", dataset_handle=clean,
                         forecast_handle=final_fc, master_handle=master, positions_handle=positions, service_level=p.service_level)
    sim = await run.call("simulate_service_level", "check the policy meets the service target", policy_handle=pol["policy_handle"],
                         max_series=60)
    an = await run.call("detect_anomalies", "unusual recent demand", handle=clean)
    mon = await run.call("monitor_forecasts", "forecast bias / accuracy monitors", backtest_handle=bt["backtest_handle"])
    exc = await run.call("scan_exceptions", "prioritised planner work queue", policy_handle=pol["policy_handle"],
                         monitor_handle=mon["monitor_handle"], anomalies_handle=an["anomalies_handle"], issues_handle=dq2["issues_handle"])
    out.update({
        "dataset_handle": ds["handle"], "clean_dataset_handle": clean, "issues_handle": dq["issues_handle"],
        "issues_after_handle": dq2["issues_handle"], "classification_handle": cl.get("classification_handle"),
        "backtest_handle": bt["backtest_handle"], "leaderboard_handle": bt["leaderboard_handle"],
        "forecast_handle": fc["forecast_handle"], "reconciled_handle": rec.get("reconciled_handle"),
        "reconciliation_report_handle": rec.get("report_handle"), "policy_handle": pol["policy_handle"],
        "simulation_handle": sim.get("simulation_handle"), "anomalies_handle": an["anomalies_handle"],
        "monitor_handle": mon["monitor_handle"], "master_handle": master, "positions_handle": positions,
        "dq_score_before": dq["scorecard"]["score"], "dq_score_after": dq2["scorecard"]["score"],
        "ensemble_vs_baseline": bt.get("ensemble_vs_baseline"),
        # the headline total is the forecast the plan acts on (reconciled when reconciliation ran)
        "forecast_total": next((round(float(t["reconciled"]), 1) for t in (rec.get("totals_by_level") or [])
                                if t.get("level") == "Total" and rec.get("reconciled_handle")), fc.get("total_forecast")),
        "forecast_total_before_reconciliation": fc.get("total_forecast"),
        "horizon": {"start": fc.get("start"), "end": fc.get("end"), "h": p.h},
        "coherence_gap_before": (rec.get("coherence_before") or {}).get("max_abs_gap"),
        "coherence_gap_after": (rec.get("coherence_after") or {}).get("max_abs_gap"),
        "inventory": {k: pol.get(k) for k in ("status_counts", "total_recommended_order_units", "total_order_value", "total_safety_stock_units")},
        "service_level_check": {k: sim.get(k) for k in ("mean_target", "mean_achieved_cycle_service_level", "share_within_2pp_of_target")},
        "exceptions": exc.get("queue"),
    })
    if p.publish_gold:
        g = await run.call("lake_publish_gold", "publish this planning run to the gold layer", run_id=p.run_id or run.run_id,
                           forecast_handle=final_fc, policy_handle=pol["policy_handle"], leaderboard_handle=bt["leaderboard_handle"],
                           issues_handle=dq2["issues_handle"])
        out["gold"] = g
    if p.report:
        rp = await run.call("build_report", "explainable Markdown run report", optional=True, title=f"Planning run {run.run_id}",
                            handles={k: v for k, v in out.items() if isinstance(v, str) and k.endswith("handle")},
                            summary={k: v for k, v in out.items() if not k.endswith("handle")})
        out["report_handle"] = rp.get("report_handle")
    return out


class MedallionParams(WeeklyParams):
    bronze_table: str = "sales"
    source: str | None = Field(default=None, description="Raw extract to land in bronze (optional if bronze already has new batches)")
    id_cols: list[str] = Field(description="Series key columns, e.g. [state, store, item]")  # type: ignore[assignment]
    time_col: str  # type: ignore[assignment]
    target_col: str  # type: ignore[assignment]
    publish_gold: bool = True


async def medallion_refresh(run: PlaybookRun, p: MedallionParams) -> dict[str, Any]:
    out: dict[str, Any] = {}
    if p.source:
        out["bronze"] = await run.call("lake_ingest_bronze", "land the raw extract in bronze", source=p.source, table=p.bronze_table)
    master = (await run.call("load_table", "item master", source=p.master_source))["handle"] if p.master_source else None
    out["silver"] = await run.call("lake_build_silver", "validate, conform and MERGE into silver", bronze_table=p.bronze_table,
                                   id_cols=p.id_cols, time_col=p.time_col, target_col=p.target_col, freq=p.freq, exog=p.exog,
                                   roles=p.roles, master_handle=master)
    wp = WeeklyParams(**{**p.model_dump(exclude={"bronze_table", "source"}), "source": f"lake:silver/{p.bronze_table}",
                         "id_cols": None, "time_col": None, "target_col": None})
    out.update(await weekly_forecast(run, wp))
    return out


BUILTIN = [
    Playbook("weekly_forecast", "End-to-end planning run: load → data quality → fix → classify → backtest → ensemble forecast → "
             "reconcile → inventory policy → simulate → anomalies/monitors → exceptions → (gold) → report.", WeeklyParams,
             weekly_forecast, ["load_dataset", "dq_check", "dq_autofix", "classify_demand", "backtest_models", "forecast",
                               "reconcile_forecast", "compute_inventory_policy", "simulate_service_level", "detect_anomalies",
                               "monitor_forecasts", "scan_exceptions", "lake_publish_gold?", "build_report"]),
    Playbook("medallion_refresh", "Lakehouse refresh: raw extract → bronze → silver (quarantine, restatements) → weekly_forecast "
             "on silver → publish gold.", MedallionParams, medallion_refresh,
             ["lake_ingest_bronze", "lake_build_silver", "…weekly_forecast…", "lake_publish_gold"]),
]
