"""Inventory Planner tools: policy (safety stock / ROP / order-up-to / EOQ / orders) and Monte Carlo validation."""

from __future__ import annotations

from typing import Any, Literal

import pandas as pd
from pydantic import BaseModel, Field

from tsharness.core.tools.definition import Risk, ToolResult, ToolRunContext, tool
from tsharness.inventory.policy import (
    POLICY_DESCRIPTIONS,
    InventoryParams,
    compute_policy,
    item_params_from_master,
    summarize_policy,
)
from tsharness.inventory.simulate import simulate_policy
from tsharness.kernel.context import Context
from tsharness.kernel.plugin import Plugin
from tsharness.tools._common import bottom_forecast, latest_positions, master_key, records, spec_of


def build_policy(store: Any, dataset_handle: str, forecast_handle: str, params: InventoryParams,
                 master_handle: str | None = None, positions_handle: str | None = None,
                 fc_override: pd.DataFrame | None = None, lead_time_add: float = 0.0, lead_time_ids: list[str] | None = None) -> pd.DataFrame:
    spec = spec_of(store, dataset_handle)
    df = store.get_frame(dataset_handle)
    fc = fc_override if fc_override is not None else bottom_forecast(store, forecast_handle)
    ip = None
    if master_handle:
        master = store.get_frame(master_handle)
        key = master_key(spec, df, master)
        if key:
            ip = item_params_from_master(df, master, key, spec.freq)
    if lead_time_add:
        if ip is None:
            ip = pd.DataFrame({"unique_id": fc["unique_id"].unique()})
        if "lead_time" not in ip.columns:
            ip["lead_time"] = params.lead_time
        sel = ip["unique_id"].isin(lead_time_ids) if lead_time_ids else pd.Series(True, index=ip.index)
        ip.loc[sel, "lead_time"] = ip.loc[sel, "lead_time"].fillna(params.lead_time) + lead_time_add
    if positions_handle:
        pos = store.get_frame(positions_handle)
        if "unique_id" not in pos.columns:
            keys = [c for c in spec.id_cols if c in pos.columns]
            pos = pos.merge(df[["unique_id", *keys]].drop_duplicates("unique_id"), on=keys, how="inner")
    else:
        pos = latest_positions(df, spec)
    return compute_policy(fc, spec.freq, params, ip, pos)


class InventoryToolsPlugin(Plugin):
    name = "tools.inventory"
    inject = ("tools", "artifacts")
    description = "Safety stock, reorder points, order-up-to levels, EOQ, order recommendations and service-level simulation."

    class Config(BaseModel):
        defaults: InventoryParams = Field(default_factory=InventoryParams)

    def apply(self, ctx: Context, config: Config) -> None:
        store = ctx.artifacts
        d = config.defaults

        class PolicyArgs(BaseModel):
            dataset_handle: str = Field(description="Dataset the forecast was built from (for on-hand and id columns)")
            forecast_handle: str = Field(description="Forecast (base fc_... or reconciled)")
            master_handle: str | None = Field(default=None, description="Item master table with lead_time_weeks, unit_cost, moq, pack_size")
            positions_handle: str | None = Field(default=None, description="Optional table with on_hand/on_order (else last on_hand in data)")
            service_level: float = Field(default=d.service_level, gt=0.5, lt=0.9999)
            service_type: Literal["cycle", "fill_rate"] = d.service_type
            review_period: float = d.review_period
            lead_time: float = Field(default=d.lead_time, description="Fallback lead time in periods")
            lead_time_std: float = d.lead_time_std
            holding_rate: float = d.holding_rate
            order_cost: float = d.order_cost

        @tool("compute_inventory_policy", risk=Risk.COMPUTE, timeout_s=600)
        def compute_inventory_policy(args: PolicyArgs, run: ToolRunContext) -> ToolResult:
            """Turn the probabilistic forecast into inventory decisions per series: safety stock (cycle service level or
            fill rate, demand + lead-time uncertainty), reorder point, order-up-to level, EOQ, recommended order now
            (pack/MOQ rounded), weeks of cover, projected stockout date and a status (ok / reorder_now / stockout_risk /
            overstock)."""
            params = InventoryParams(**{k: v for k, v in args.model_dump().items() if k in InventoryParams.model_fields})
            pol = build_policy(store, args.dataset_handle, args.forecast_handle, params, args.master_handle, args.positions_handle)
            meta = store.put_frame(pol, "inventory", parents=[h for h in (args.dataset_handle, args.forecast_handle, args.master_handle,
                                                                           args.positions_handle) if h],
                                   params={"inventory_params": params.model_dump()},
                                   description=f"inventory policy @ {params.service_level:.0%} {params.service_type} service",
                                   session_id=run.session_id)
            urgent = pol[pol["status"].isin(["stockout_risk", "reorder_now"])].sort_values("order_value", ascending=False)
            return ToolResult(summary={
                "policy_handle": meta.id, **summarize_policy(pol),
                "urgent_orders": records(urgent[["unique_id", "status", "on_hand", "reorder_point", "order_up_to",
                                                 "recommended_order", "order_value", "projected_stockout"]], 10),
                "column_descriptions": POLICY_DESCRIPTIONS,
            }, artifacts=[meta.id])

        class SimArgs(BaseModel):
            policy_handle: str
            periods: int = Field(default=300, ge=50, le=2000)
            reps: int = Field(default=150, ge=20, le=1000)
            max_series: int = Field(default=200, ge=1, le=5000)

        @tool("simulate_service_level", risk=Risk.COMPUTE, timeout_s=900)
        def simulate_service_level(args: SimArgs, run: ToolRunContext) -> ToolResult:
            """Monte Carlo check of the policy: simulate demand and lead-time uncertainty under the computed order-up-to
            levels and report achieved cycle service level and fill rate vs target (gap in percentage points)."""
            pol = store.get_frame(args.policy_handle)
            sim = simulate_policy(pol, args.periods, args.reps, args.max_series)
            meta = store.put_frame(sim, "simulation", parents=[args.policy_handle], params={"periods": args.periods, "reps": args.reps},
                                   description="service-level simulation", session_id=run.session_id)
            within = float((sim["gap_pp"].abs() <= 2).mean()) if len(sim) else None
            return ToolResult(summary={
                "simulation_handle": meta.id, "series_simulated": int(len(sim)),
                "mean_target": round(float(sim["target"].mean()), 4) if len(sim) else None,
                "mean_achieved_cycle_service_level": round(float(sim["achieved_cycle_service_level"].mean()), 4) if len(sim) else None,
                "mean_achieved_fill_rate": round(float(sim["achieved_fill_rate"].mean()), 4) if len(sim) else None,
                "share_within_2pp_of_target": round(within, 4) if within is not None else None,
                "worst_gaps": records(sim.reindex(sim["gap_pp"].sort_values().index)[["unique_id", "target", "achieved_cycle_service_level", "gap_pp"]], 5),
            }, artifacts=[meta.id])

        for t in (compute_inventory_policy, simulate_service_level):
            ctx.track(ctx.tools.register(t))
