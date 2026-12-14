"""Forecast Scientist tools: demand classification, backtesting/model selection, ensemble forecast, reconciliation."""

from __future__ import annotations

from typing import Any, Literal

import pandas as pd
from pydantic import BaseModel, Field

from tsharness.core.tools.definition import Risk, ToolResult, ToolRunContext, tool
from tsharness.data.schema import DatasetSpec, season_length
from tsharness.forecasting.classify import class_summary, classify_demand
from tsharness.forecasting.engine import ForecastConfig, backtest, final_forecast, qcols
from tsharness.forecasting.metrics import METRIC_DESCRIPTIONS
from tsharness.forecasting.models import (
    ModelRegistry,
    builtin_ml_models,
    builtin_stats_models,
    foundation_models,
)
from tsharness.kernel.context import Context
from tsharness.kernel.plugin import Plugin
from tsharness.reconcile.core import METHOD_DESCRIPTIONS, METHODS
from tsharness.reconcile.pipeline import compare_methods, reconcile_forecasts


class ModelsPlugin(Plugin):
    name = "forecasting.models"
    provides = ("models",)
    description = "Model registry with statistical, intermittent, global ML and (optional) foundation models."

    class Config(BaseModel):
        disabled: list[str] = Field(default_factory=list)
        enable_foundation: bool = True

    def apply(self, ctx: Context, config: Config) -> None:
        reg = ModelRegistry()
        specs = builtin_stats_models() + builtin_ml_models() + (foundation_models() if config.enable_foundation else [])
        for s in specs:
            if s.name not in config.disabled:
                ctx.track(reg.add(s))
        ctx.provide("models", reg)


def _spec(store: Any, handle: str) -> DatasetSpec:
    return DatasetSpec(**(store.find_param(handle, "spec") or {}))


def _round_records(df: pd.DataFrame, n: int = 20) -> list[dict[str, Any]]:
    return df.head(n).round(4).to_dict("records")


class ForecastToolsPlugin(Plugin):
    name = "tools.forecast"
    inject = ("tools", "artifacts", "models")
    description = "Classification, backtesting, ensemble forecasting and hierarchical reconciliation tools."

    class Config(BaseModel):
        defaults: ForecastConfig = Field(default_factory=ForecastConfig)

    def apply(self, ctx: Context, config: Config) -> None:
        store, reg = ctx.artifacts, ctx.models

        class HandleArgs(BaseModel):
            handle: str = Field(description="Dataset handle (ds_...)")

        @tool("classify_demand", risk=Risk.COMPUTE, concurrency_safe=True)
        def classify_demand_tool(args: HandleArgs, run: ToolRunContext) -> ToolResult:
            """Classify every series as smooth / erratic / intermittent / lumpy / short / inactive (ADI–CV²) and show
            which model families each class is routed to."""
            df = store.get_frame(args.handle)
            cl = classify_demand(df)
            meta = store.put_frame(cl, "classification", parents=[args.handle], description="demand classification",
                                   session_id=run.session_id)
            summ = class_summary(cl)
            routing = {c: reg.candidates(c) for c in summ}
            return ToolResult(summary={"classification_handle": meta.id, "classes": summ, "model_routing": routing},
                              artifacts=[meta.id])

        class BacktestArgs(BaseModel):
            handle: str
            h: int = Field(default=config.defaults.h, ge=1, le=104, description="Horizon (periods)")
            n_windows: int = Field(default=config.defaults.n_windows, ge=1, le=8, description="Rolling-origin backtest windows")
            models: list[str] | None = Field(default=None, description="Restrict candidate models (default: by demand class)")
            ensemble: Literal["weighted", "median", "best"] = "weighted"
            quantiles: list[float] = Field(default_factory=lambda: list(config.defaults.quantiles))

        def _cfg(handle: str, a: BacktestArgs | Any) -> ForecastConfig:
            spec = _spec(store, handle)
            return config.defaults.model_copy(update={
                "h": a.h, "n_windows": getattr(a, "n_windows", config.defaults.n_windows), "models": getattr(a, "models", None),
                "ensemble": getattr(a, "ensemble", "weighted"), "quantiles": getattr(a, "quantiles", config.defaults.quantiles),
                "freq": spec.freq, "season": season_length(spec.freq), "exog": spec.exog or None,
            })

        def _run_backtest(handle: str, cfg: ForecastConfig, session_id: str | None) -> tuple[str, str, Any]:
            df = store.get_frame(handle)
            bt = backtest(df, cfg, reg)
            cv_meta = store.put_frame(bt.cv, "backtest", parents=[handle], params={"config": cfg.model_dump()},
                                      description=f"rolling-origin backtest ({cfg.n_windows} windows × {cfg.h} periods)", session_id=session_id)
            lb_meta = store.put_json({
                "config": cfg.model_dump(), "baseline": bt.baseline, "honest_holdout": bt.honest,
                "leaderboard_all_windows": bt.leaderboard.to_dict("records"),
                "leaderboard_holdout": bt.holdout_leaderboard.to_dict("records"),
                "weights": bt.weights.to_dict("records"),
                "classes": bt.classes.to_dict("records"),
                "timings": bt.timings, "metric_descriptions": METRIC_DESCRIPTIONS,
            }, "leaderboard", parents=[handle, cv_meta.id], description="model leaderboard + ensemble weights", session_id=session_id)
            return cv_meta.id, lb_meta.id, bt

        @tool("backtest_models", risk=Risk.COMPUTE, timeout_s=3600)
        def backtest_models(args: BacktestArgs, run: ToolRunContext) -> ToolResult:
            """Rolling-origin backtest of all candidate models (routed by demand class) with MASE/RMSSE/WAPE/bias/
            quantile loss/coverage. Ensemble weights are fitted on earlier windows and scored on the last window
            (honest holdout). Returns leaderboards and the best model per series."""
            cfg = _cfg(args.handle, args)
            bt_id, lb_id, bt = _run_backtest(args.handle, cfg, run.session_id)
            hold = bt.holdout_leaderboard
            ens = hold[hold["model"] == "Ensemble"]
            base = hold[hold["model"] == bt.baseline]
            winners = bt.weights.sort_values("weight", ascending=False).drop_duplicates("unique_id")["model"].value_counts()
            summary = {
                "backtest_handle": bt_id, "leaderboard_handle": lb_id, "honest_holdout": bt.honest, "baseline": bt.baseline,
                "holdout_leaderboard": _round_records(hold, 15),
                "ensemble_vs_baseline": {
                    "ensemble_mase": float(ens["mase"].iloc[0]) if len(ens) else None,
                    "baseline_mase": float(base["mase"].iloc[0]) if len(base) else None,
                    "improvement_pct": round(float((1 - ens["mase"].iloc[0] / base["mase"].iloc[0]) * 100), 2) if len(ens) and len(base) else None,
                },
                "top_model_by_series_count": {k: int(v) for k, v in winners.items()},
                "timings": bt.timings,
            }
            return ToolResult(summary=summary, artifacts=[bt_id, lb_id])

        class ForecastArgs(BaseModel):
            handle: str
            h: int = Field(default=config.defaults.h, ge=1, le=104)
            leaderboard_handle: str | None = Field(default=None, description="Reuse a backtest (else one is run)")
            n_windows: int = Field(default=config.defaults.n_windows, ge=1, le=8)
            ensemble: Literal["weighted", "median", "best"] = "weighted"
            future_exog_handle: str | None = Field(default=None, description="Optional table with unique_id, ds and planned price/promo")
            quantiles: list[float] = Field(default_factory=lambda: list(config.defaults.quantiles))

        @tool("forecast", risk=Risk.COMPUTE, timeout_s=3600)
        def forecast_tool(args: ForecastArgs, run: ToolRunContext) -> ToolResult:
            """Produce the production forecast: per-series weighted ensemble of the best backtested models, with
            calibrated prediction intervals (q10/q50/q90). Runs a backtest first unless leaderboard_handle is given."""
            cfg = _cfg(args.handle, args)
            df = store.get_frame(args.handle)
            if args.leaderboard_handle:
                lb = store.get_json(args.leaderboard_handle)
                weights = pd.DataFrame(lb["weights"])
                bt_handle = store.meta(args.leaderboard_handle).parents[-1]
                cv = store.get_frame(bt_handle)
                lb_id = args.leaderboard_handle
                hold = pd.DataFrame(lb["leaderboard_holdout"])
            else:
                bt_handle, lb_id, bt = _run_backtest(args.handle, cfg, run.session_id)
                weights, cv, hold = bt.weights, bt.cv, bt.holdout_leaderboard
            Xf = store.get_frame(args.future_exog_handle) if args.future_exog_handle else None
            fc = final_forecast(df, cfg, reg, weights, X_future=Xf, cv=cv)
            meta = store.put_frame(fc, "forecast", parents=[h for h in (args.handle, lb_id, args.future_exog_handle) if h],
                                   params={"h": cfg.h, "freq": cfg.freq, "quantiles": cfg.quantiles, "ensemble": cfg.ensemble},
                                   description=f"{cfg.h}-period ensemble forecast with intervals", session_id=run.session_id)
            ens = fc[fc["model"] == "Ensemble"]
            by_period = ens.groupby("ds")[["yhat", *qcols(cfg.quantiles)]].sum().round(1)
            top = ens.groupby("unique_id")["yhat"].sum().sort_values(ascending=False).head(8).round(1)
            hold_ens = hold[hold["model"] == "Ensemble"] if "model" in hold else pd.DataFrame()
            return ToolResult(summary={
                "forecast_handle": meta.id, "leaderboard_handle": lb_id, "series": int(ens["unique_id"].nunique()), "h": cfg.h,
                "start": str(ens["ds"].min().date()), "end": str(ens["ds"].max().date()),
                "total_forecast": round(float(ens["yhat"].sum()), 1),
                "total_by_period": {str(k.date()): v for k, v in by_period.to_dict("index").items()},
                "top_series": {k: float(v) for k, v in top.items()},
                "expected_accuracy_from_holdout": hold_ens.round(4).to_dict("records")[0] if len(hold_ens) else None,
            }, artifacts=[meta.id])

        class ReconcileArgs(BaseModel):
            dataset_handle: str
            forecast_handle: str = Field(description="Bottom-level forecast (from the forecast tool)")
            levels: list[str] | None = Field(default=None, description="Hierarchy top->bottom (default: dataset spec hierarchy)")
            method: str = Field(default="mint_shrink", description=f"One of {', '.join(METHODS)}")
            middle_level: str | None = Field(default=None, description="For middle_out: the level to forecast at")

        @tool("reconcile_forecast", risk=Risk.COMPUTE, timeout_s=1800)
        def reconcile_tool(args: ReconcileArgs, run: ToolRunContext) -> ToolResult:
            """Make forecasts coherent across the hierarchy (Forecast_parent = Σ Forecast_children): builds base forecasts for
            every aggregate node, reports the incoherence gaps, and reconciles with bottom-up, top-down (historical or
            forecast proportions), middle-out or MinT (ols, wls_struct, wls_var, mint_cov, mint_shrink)."""
            spec = _spec(store, args.dataset_handle)
            levels = args.levels or spec.hierarchy
            if not levels:
                return ToolResult(summary={"error": "NO_HIERARCHY", "message": "dataset has no hierarchy; pass levels"}, is_error=True)
            df = store.get_frame(args.dataset_handle)
            fc = store.get_frame(args.forecast_handle)
            bottom = fc[fc["model"] == "Ensemble"] if "model" in fc.columns else fc
            q = store.meta(args.forecast_handle).params.get("quantiles", [0.1, 0.5, 0.9])
            out, info = reconcile_forecasts(df, bottom, levels, args.method, freq=spec.freq, season=season_length(spec.freq),
                                            registry=reg, quantiles=q, middle_level=args.middle_level)
            meta = store.put_frame(out, "forecast", parents=[args.dataset_handle, args.forecast_handle],
                                   params={"reconciled": True, "method": args.method, "levels": levels, "quantiles": q},
                                   description=f"hierarchically reconciled forecast ({args.method})", session_id=run.session_id)
            info_meta = store.put_json(info, "json", parents=[meta.id], description="reconciliation report", session_id=run.session_id)
            return ToolResult(summary={"reconciled_handle": meta.id, "report_handle": info_meta.id, **{
                k: info[k] for k in ("method", "description", "levels", "nodes", "bottom_series", "totals_by_level")},
                "coherence_before": {k: info["coherence_before"][k] for k in ("coherent", "max_abs_gap", "total_abs_gap") if k in info["coherence_before"]}
                | {"worst_parents": info["coherence_before"].get("parents", [])[:5]},
                "coherence_after": {k: info["coherence_after"][k] for k in ("coherent", "max_abs_gap") if k in info["coherence_after"]},
                **({"shrinkage_lambda": info["shrinkage_lambda"]} if "shrinkage_lambda" in info else {}),
            }, artifacts=[meta.id, info_meta.id])

        class CompareArgs(BaseModel):
            dataset_handle: str
            levels: list[str] | None = None
            h: int = Field(default=config.defaults.h, ge=1, le=52)
            methods: list[str] | None = None
            middle_level: str | None = None

        @tool("compare_reconciliation", risk=Risk.COMPUTE, timeout_s=1800)
        def compare_tool(args: CompareArgs, run: ToolRunContext) -> ToolResult:
            """Score every reconciliation method on a holdout (last h periods): MASE per hierarchy level, so you can pick
            the method that is most accurate where it matters (e.g. store/SKU for replenishment, total for S&OP)."""
            spec = _spec(store, args.dataset_handle)
            levels = args.levels or spec.hierarchy
            df = store.get_frame(args.dataset_handle)
            tab = compare_methods(df, levels, h=args.h, freq=spec.freq, season=season_length(spec.freq), registry=reg,
                                  methods=args.methods, middle_level=args.middle_level)
            meta = store.put_frame(tab, "table", parents=[args.dataset_handle], description="reconciliation method comparison",
                                   session_id=run.session_id)
            return ToolResult(summary={"comparison_handle": meta.id, "results": tab.drop(columns=["description"], errors="ignore").to_dict("records"),
                                       "best_overall": tab.iloc[0]["method"]}, artifacts=[meta.id])

        @tool("list_models", risk=Risk.READ, concurrency_safe=True)
        def list_models(args: BaseModel, run: ToolRunContext) -> ToolResult:
            """List forecasting models, their family, the demand classes they are used for, and reconciliation methods."""
            return ToolResult(summary={
                "models": [{"name": s.name, "family": s.family, "classes": list(s.classes), "default": s.default,
                            "description": s.description} for s in reg.list()],
                "reconciliation_methods": METHOD_DESCRIPTIONS,
                "metrics": METRIC_DESCRIPTIONS,
            })

        for t in (classify_demand_tool, backtest_models, forecast_tool, reconcile_tool, compare_tool, list_models):
            ctx.track(ctx.tools.register(t))
