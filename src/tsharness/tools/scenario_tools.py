"""What-if and cold-start tools."""

from __future__ import annotations

from typing import Any

import pandas as pd
from pydantic import BaseModel, Field

from tsharness.core.tools.definition import Risk, ToolResult, ToolRunContext, tool
from tsharness.inventory.policy import InventoryParams
from tsharness.kernel.context import Context
from tsharness.kernel.plugin import Plugin
from tsharness.scenarios.coldstart import coldstart_forecast, find_analogs
from tsharness.scenarios.whatif import Lever, Scenario, apply_scenario, compare, estimate_elasticity
from tsharness.tools._common import bottom_forecast, keys_frame, master_key, records, spec_of
from tsharness.tools.inventory_tools import build_policy


class ScenarioToolsPlugin(Plugin):
    name = "tools.scenarios"
    inject = ("tools", "artifacts")
    description = "What-if scenarios (price, promo, demand and lead-time shocks, service level) and cold-start forecasts."

    def apply(self, ctx: Context, config: Any) -> None:
        store = ctx.artifacts

        class ScenarioArgs(BaseModel):
            dataset_handle: str | None = Field(default=None, description="Default: the current plan's clean dataset")
            forecast_handle: str | None = Field(default=None, description="Default: the current plan's reconciled forecast")
            name: str = Field(description="Short scenario name, e.g. 'North price +5%'")
            levers: list[Lever] = Field(description="Changes to apply. Lever types: demand_shock (value=+0.15 for +15%), "
                                                    "price_change (value=0.05 for +5%; elasticity estimated), promo (lift estimated), "
                                                    "lead_time (value=+2 periods), service_level (value=0.98). Optional filter "
                                                    "{column:[values]} and start/end dates.")
            master_handle: str | None = Field(default=None, description="Default: the current plan's item master")
            positions_handle: str | None = Field(default=None, description="On-hand/on-order table. Default: the current plan's positions, "
                                                                           "so the baseline equals the plan's own inventory policy")
            service_level: float = 0.95

        def plan_handles(args: ScenarioArgs) -> tuple[dict[str, str | None], str | None]:
            """Fill missing handles from the current plan, so a bare what-if compares against the plan the user sees."""
            lr = (ctx.playbooks.last_run or {}) if ctx.has("playbooks") else {}
            r = lr.get("result") or {}
            plan_fc = {r.get("reconciled_handle"), r.get("forecast_handle")} - {None}
            h = {"dataset": args.dataset_handle or r.get("clean_dataset_handle") or r.get("dataset_handle"),
                 "forecast": args.forecast_handle or r.get("reconciled_handle") or r.get("forecast_handle"),
                 "master": args.master_handle, "positions": args.positions_handle}
            if not h["dataset"] or not h["forecast"]:
                raise ValueError("no dataset_handle/forecast_handle given and there is no current plan: run a planning playbook first")
            on_plan = h["forecast"] in plan_fc
            if on_plan:
                h["master"] = h["master"] or r.get("master_handle")
                h["positions"] = h["positions"] or r.get("positions_handle")
            return h, (lr.get("run_id") if on_plan else None)

        @tool("run_scenario", risk=Risk.COMPUTE, timeout_s=900)
        def run_scenario(args: ScenarioArgs, run: ToolRunContext) -> ToolResult:
            """Run a what-if scenario on top of the baseline forecast: adjust demand (price elasticity / promo lift are
            estimated from history), lead times or service level, recompute the inventory policy, and compare scenario
            vs baseline (demand, revenue, safety stock, orders, stockout-risk count). With no handles it runs on the
            current plan, so the baseline numbers equal the plan's."""
            h, plan_run = plan_handles(args)
            args = args.model_copy(update={"dataset_handle": h["dataset"], "forecast_handle": h["forecast"],
                                           "master_handle": h["master"], "positions_handle": h["positions"]})
            spec = spec_of(store, args.dataset_handle)
            df = store.get_frame(args.dataset_handle)
            base_fc = bottom_forecast(store, args.forecast_handle)
            sc = Scenario(name=args.name, levers=args.levers)
            scen_fc, info = apply_scenario(base_fc, sc, df, keys_frame(df, spec), spec.role("price"), spec.role("promo"))
            ov = info["overrides"]
            p_base = InventoryParams(service_level=args.service_level)
            p_scen = InventoryParams(service_level=ov["service_level"] or args.service_level)
            base_pol = build_policy(store, args.dataset_handle, args.forecast_handle, p_base, args.master_handle, args.positions_handle)
            scen_pol = build_policy(store, args.dataset_handle, args.forecast_handle, p_scen, args.master_handle, args.positions_handle,
                                    fc_override=scen_fc,
                                    lead_time_add=ov["lead_time_add"], lead_time_ids=ov["lead_time_ids"])
            price = None
            if spec.role("price") and spec.role("price") in df.columns:
                price = df.sort_values("ds").groupby("unique_id")[spec.role("price")].last()
            cmp = compare(base_fc, scen_fc, base_pol, scen_pol, price)
            out = scen_fc.assign(model="Ensemble", scenario=args.name)
            meta = store.put_frame(out, "scenario", parents=[args.dataset_handle, args.forecast_handle],
                                   params={"scenario": sc.model_dump(), "assumptions": info["assumptions"]},
                                   description=f"scenario: {args.name}", session_id=run.session_id)
            pol_meta = store.put_frame(scen_pol, "inventory", parents=[meta.id], params={"scenario": args.name},
                                       description=f"inventory policy under scenario {args.name}", session_id=run.session_id)
            by_period = pd.DataFrame({"baseline": base_fc.groupby("ds")["yhat"].sum(), "scenario": scen_fc.groupby("ds")["yhat"].sum()}).round(1)
            return ToolResult(summary={
                "scenario_handle": meta.id, "scenario_policy_handle": pol_meta.id, "name": args.name,
                "baseline": f"current plan (run {plan_run}), same positions and service level" if plan_run else
                            ("given forecast" + ("" if args.positions_handle else "; no positions table, so on-hand comes from the dataset's latest values")),
                "assumptions": info["assumptions"], "comparison": cmp,
                "by_period": {str(k.date()): v for k, v in by_period.to_dict("index").items()},
            }, artifacts=[meta.id, pol_meta.id])

        class ElasticityArgs(BaseModel):
            dataset_handle: str

        @tool("estimate_price_elasticity", risk=Risk.COMPUTE, concurrency_safe=True)
        def estimate_price_elasticity(args: ElasticityArgs, run: ToolRunContext) -> ToolResult:
            """Estimate own-price elasticity of demand from history (log-log regression with series fixed effects)."""
            spec = spec_of(store, args.dataset_handle)
            col = spec.role("price")
            if not col:
                return ToolResult(summary={"error": "NO_PRICE", "message": "dataset has no price role"}, is_error=True)
            return ToolResult(summary=estimate_elasticity(store.get_frame(args.dataset_handle), col, spec.role("promo")))

        class ColdArgs(BaseModel):
            dataset_handle: str
            master_handle: str = Field(description="Item master with attributes (category, brand, price...)")
            new_item: str = Field(description="New item id, e.g. SKU-99")
            attributes: dict[str, Any] = Field(description="New item attributes, e.g. {category: Snacks, brand: BrandA, base_price: 4.5}")
            h: int = Field(default=12, ge=1, le=104)
            k: int = Field(default=5, ge=1, le=20)
            locations: int | None = Field(default=None, description="Scale per-location: number of locations the item launches in "
                                                                    "(default: same coverage as the analogs)")

        @tool("coldstart_forecast", risk=Risk.COMPUTE)
        def coldstart(args: ColdArgs, run: ToolRunContext) -> ToolResult:
            """Forecast a new item with no history from similar existing items (analogs by attribute similarity): their
            launch curves (or recent level) weighted by similarity, with an interval from the analog spread."""
            spec = spec_of(store, args.dataset_handle)
            df = store.get_frame(args.dataset_handle)
            master = store.get_frame(args.master_handle)
            key = master_key(spec, df, master)
            if not key:
                return ToolResult(summary={"error": "NO_KEY", "message": "no common item column between master and dataset"}, is_error=True)
            have = set(df[key].astype(str))
            an = find_analogs(master, key, args.attributes, k=args.k, exclude=[args.new_item], candidates=have)
            price_col = next((c for c in ("base_price", "price", "list_price") if c in master.columns), None)
            ratio = None
            if price_col and isinstance(args.attributes.get(price_col), (int, float)):
                ratio = {r[key]: float(args.attributes[price_col]) / float(r[price_col]) for _, r in an.iterrows() if r[price_col]}
            scale = 1.0
            if args.locations:
                locs = df[df[key].isin(an[key])].groupby(key)["unique_id"].nunique().mean()
                scale = args.locations / max(float(locs), 1.0)
            start = df["ds"].max() + pd.tseries.frequencies.to_offset(spec.freq or "W")
            fc, info = coldstart_forecast(df, an, key, args.new_item, args.h, start, spec.freq or "W", price_ratio=ratio, scale=scale)
            meta = store.put_frame(fc, "forecast", parents=[args.dataset_handle, args.master_handle],
                                   params={"coldstart": True, "attributes": args.attributes, "h": args.h, "quantiles": [0.1, 0.5, 0.9]},
                                   description=f"cold-start forecast for {args.new_item}", session_id=run.session_id)
            return ToolResult(summary={"forecast_handle": meta.id, "new_item": args.new_item, **info,
                                       "analog_table": records(an[[key, "similarity", *[c for c in args.attributes if c in an.columns]]], args.k),
                                       "first_periods": records(fc[["ds", "yhat", "q10", "q90"]], 4)}, artifacts=[meta.id])

        for t in (run_scenario, estimate_price_elasticity, coldstart):
            ctx.track(ctx.tools.register(t))
