"""End-to-end reconciliation: aggregate history to every node, produce base forecasts for the upper levels,
reconcile with the chosen method and report coherence before/after. Also compares methods on a holdout."""

from __future__ import annotations

from typing import Any

import numpy as np
import pandas as pd

from tsharness.forecasting.engine import combine, qcols, run_models
from tsharness.forecasting.metrics import scale_for_series
from tsharness.forecasting.models import ModelRegistry
from tsharness.reconcile.core import (
    METHOD_DESCRIPTIONS,
    METHODS,
    Hierarchy,
    aggregate,
    build_hierarchy,
    coherence_report,
    reconcile,
    ses_residuals,
)

QUICK_MODELS = ("MSTL", "AutoETS", "SeasonalNaive")


def hierarchy_from(df: pd.DataFrame, levels: list[str]) -> Hierarchy:
    missing = [lv for lv in levels if lv not in df.columns]
    if missing:
        raise ValueError(f"hierarchy columns {missing} not in dataset (columns: {list(df.columns)[:30]})")
    return build_hierarchy(df[["unique_id", *levels]].drop_duplicates("unique_id"), levels)


def _long(hist: pd.DataFrame, nodes: list[str]) -> pd.DataFrame:
    d = hist[nodes].copy()
    d.index.name = "ds"
    return d.reset_index().melt(id_vars="ds", var_name="unique_id", value_name="y")[["unique_id", "ds", "y"]]


def quick_base(hist: pd.DataFrame, nodes: list[str], h: int, freq: str, season: int, registry: ModelRegistry,
               quantiles: list[float]) -> pd.DataFrame:
    """Median of a few robust statistical models per node (fast base forecasts for aggregated series)."""
    long = _long(hist, nodes)
    models = [m for m in QUICK_MODELS if m in registry.names()]
    plan = {m: list(nodes) for m in models}
    fc = run_models(long, h, freq, season, plan, registry, quantiles, None, None)
    w = pd.DataFrame([{"unique_id": n, "model": m, "weight": 1.0} for n in nodes for m in models])
    out = combine(fc, w, "median", quantiles, name="Base")
    for c in ["yhat", *qcols(quantiles)]:
        out[c] = out[c].clip(lower=0)
    return out


def reconcile_forecasts(df: pd.DataFrame, bottom_fc: pd.DataFrame, levels: list[str], method: str, *, freq: str, season: int,
                        registry: ModelRegistry, quantiles: list[float], middle_level: str | None = None) -> tuple[pd.DataFrame, dict[str, Any]]:
    H = hierarchy_from(df, levels)
    hist = aggregate(df, H)
    upper = [n for n in H.nodes if n not in set(H.bottom)]
    h = int(bottom_fc.groupby("unique_id")["ds"].nunique().max())
    up = quick_base(hist, upper, h, freq, season, registry, quantiles)
    bf = bottom_fc[["unique_id", "ds", "yhat", *[c for c in qcols(quantiles) if c in bottom_fc.columns]]].copy()
    base_long = pd.concat([up.drop(columns=["model"]), bf], ignore_index=True)
    grid = sorted(bf["ds"].unique())
    base_w = base_long.pivot_table(index="ds", columns="unique_id", values="yhat", aggfunc="sum").reindex(index=grid, columns=H.nodes).fillna(0.0)
    before = coherence_report(base_w, H)
    res = ses_residuals(hist, season)
    rec, info = reconcile(base_w.to_numpy().T, H, method, residuals=res, history_bottom=hist[H.bottom].to_numpy(),
                          middle_level=middle_level)
    rec_w = pd.DataFrame(rec.T, index=base_w.index, columns=H.nodes)
    after = coherence_report(rec_w, H)
    lvl = dict(zip(H.nodes, H.levels))
    def _melt(w: pd.DataFrame, name: str) -> pd.DataFrame:
        m = w.copy()
        m.index.name, m.columns.name = "ds", None
        return m.reset_index().melt(id_vars="ds", var_name="node", value_name=name)

    out = _melt(base_w, "base").merge(_melt(rec_w, "reconciled"), on=["ds", "node"])
    out["level"] = out["node"].map(lvl)
    out["is_bottom"] = out["node"].isin(set(H.bottom))
    q = base_long.set_index(["unique_id", "ds"])
    for c in qcols(quantiles):
        if c in q.columns:
            shift = out["reconciled"] - out["base"]
            vals = q[c].reindex(pd.MultiIndex.from_arrays([out["node"], out["ds"]])).to_numpy()
            out[c] = np.clip(vals + shift.to_numpy(), 0, None)
    out = out.sort_values(["level", "node", "ds"]).reset_index(drop=True)
    totals = out.groupby("level")[["base", "reconciled"]].sum().round(2)
    info.update({
        "levels": H.level_names, "nodes": H.n, "bottom_series": len(H.bottom),
        "coherence_before": before, "coherence_after": after,
        "totals_by_level": totals.reset_index().to_dict("records"),
        "covariance_proxy": "one-step in-sample errors of exponential smoothing fitted independently per node" if method in ("wls_var", "mint_cov", "mint_shrink") else None,
    })
    return out, info


def compare_methods(df: pd.DataFrame, levels: list[str], *, h: int, freq: str, season: int, registry: ModelRegistry,
                    methods: list[str] | None = None, middle_level: str | None = None) -> pd.DataFrame:
    """Holdout comparison: train on all but the last ``h`` periods, base-forecast every node, reconcile with each
    method, score MASE per level (lower is better). Returns methods × levels plus an overall column."""
    H = hierarchy_from(df, levels)
    hist = aggregate(df, H)
    train, test = hist.iloc[:-h], hist.iloc[-h:]
    base = quick_base(train, H.nodes, h, freq, season, registry, [0.5])
    base_w = base.pivot_table(index="ds", columns="unique_id", values="yhat").reindex(columns=H.nodes).fillna(0.0)
    base_w = base_w.iloc[:h]
    res = ses_residuals(train, season)
    scale = np.array([scale_for_series(train[n].to_numpy(), season)[0] for n in H.nodes])
    rows = []
    ms = methods or [m for m in METHODS]
    candidates = [("base (incoherent)", base_w.to_numpy().T)]
    for m in ms:
        try:
            rec, _ = reconcile(base_w.to_numpy().T, H, m, residuals=res, history_bottom=train[H.bottom].to_numpy(), middle_level=middle_level)
            candidates.append((m, rec))
        except Exception as e:  # noqa: BLE001
            rows.append({"method": m, "error": str(e)})
    actual = test.to_numpy().T  # nodes × h
    for name, fc in candidates:
        mase = np.mean(np.abs(fc - actual), axis=1) / np.maximum(scale, 1e-9)
        row: dict[str, Any] = {"method": name}
        for lv in H.level_names:
            sel = [i for i, x in enumerate(H.levels) if x == lv]
            row[f"mase_{lv}"] = round(float(np.mean(mase[sel])), 4)
        row["mase_all_levels"] = round(float(np.mean([row[f"mase_{lv}"] for lv in H.level_names])), 4)
        row["description"] = METHOD_DESCRIPTIONS.get(name, "independent base forecasts per level (not coherent)")
        rows.append(row)
    return pd.DataFrame(rows).sort_values("mase_all_levels", na_position="last").reset_index(drop=True)
