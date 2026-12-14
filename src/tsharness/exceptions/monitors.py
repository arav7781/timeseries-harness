"""Forecast-health monitors: tracking signal (bias), accuracy breach and interval coverage per series.

Tracking signal TS = Σ(actual − forecast) / MAD(actual − forecast) over the monitored periods.
|TS| > 4 is the classic control limit for *one-step* errors. Backtest errors are multi-step forecasts from a few
origins (strongly correlated within a window), which inflates TS, so a bias flag additionally requires the bias ratio
Σe/Σ|e| to exceed 0.5 *and* every backtest window to err in the same direction.
WAPE breach: Σ|e| / Σ|actual| above a threshold (and well above what the backtest promised).
"""

from __future__ import annotations

from typing import Any

import numpy as np
import pandas as pd

MONITOR_DESCRIPTIONS = {
    "tracking_signal": "cumulative forecast error divided by mean absolute error; |TS|>4 means persistent bias",
    "bias_pct": "Σ(forecast − actual)/Σ actual; positive = over-forecasting",
    "bias_ratio": "Σ(actual − forecast)/Σ|actual − forecast| in [-1, 1]; ±1 = every error in the same direction",
    "windows_same_sign": "all backtest windows under- (or all over-) forecast",
    "wape": "Σ|forecast − actual| / Σ actual over the monitored periods",
    "coverage_80": "share of actuals inside the 80% prediction interval (should be ≈ 0.80)",
}


def monitor_forecasts(cv: pd.DataFrame, model: str = "Ensemble", ts_limit: float = 4.0, wape_limit: float = 0.5,
                      min_volume: float = 1.0) -> pd.DataFrame:
    """``cv``: backtest/actuals frame with unique_id, ds, model, y, yhat (and optional q10/q90)."""
    d = cv[cv["model"] == model] if "model" in cv.columns else cv
    rows = []
    for uid, g in d.groupby("unique_id"):
        e = (g["y"] - g["yhat"]).to_numpy(dtype=float)
        a = g["y"].to_numpy(dtype=float)
        mad = float(np.mean(np.abs(e))) if len(e) else 0.0
        ts = float(e.sum() / mad) if mad > 0 else 0.0
        vol = float(np.abs(a).sum())
        wape = float(np.abs(e).sum() / vol) if vol > 0 else np.nan
        bias = float(-e.sum() / vol) if vol > 0 else np.nan
        cov = None
        if {"q10", "q90"} <= set(g.columns):
            cov = float(((g["y"] >= g["q10"]) & (g["y"] <= g["q90"])).mean())
        abs_e = float(np.abs(e).sum())
        bias_ratio = float(e.sum() / abs_e) if abs_e > 0 else 0.0
        if "cutoff" in g.columns and g["cutoff"].nunique() >= 2:
            wsum = (g["y"] - g["yhat"]).groupby(g["cutoff"]).sum()
            same = bool((wsum > 0).all() or (wsum < 0).all())
        else:
            same = True
        flags = []
        if abs(ts) > ts_limit and abs(bias_ratio) >= 0.5 and same:
            flags.append("bias_under" if ts > 0 else "bias_over")
        if vol >= min_volume * len(g) and np.isfinite(wape) and wape > wape_limit:
            flags.append("accuracy_breach")
        if cov is not None and len(g) >= 8 and cov < 0.5:
            flags.append("interval_miscalibrated")
        rows.append({"unique_id": uid, "periods": int(len(g)), "volume": round(vol, 2), "tracking_signal": round(ts, 2),
                     "bias_ratio": round(bias_ratio, 3), "windows_same_sign": same,
                     "bias_pct": round(bias * 100, 2) if np.isfinite(bias) else None,
                     "wape": round(wape, 4) if np.isfinite(wape) else None, "coverage_80": cov, "flags": flags})
    return pd.DataFrame(rows)


def monitor_summary(mon: pd.DataFrame) -> dict[str, Any]:
    flags = mon["flags"].explode().dropna().value_counts() if len(mon) else pd.Series(dtype=int)
    return {"series": int(len(mon)), "flag_counts": {k: int(v) for k, v in flags.items()},
            "median_abs_tracking_signal": round(float(mon["tracking_signal"].abs().median()), 2) if len(mon) else None,
            "worst_bias": mon.reindex(mon["tracking_signal"].abs().sort_values(ascending=False).index).head(5)[
                ["unique_id", "tracking_signal", "bias_ratio", "bias_pct", "wape"]].to_dict("records") if len(mon) else []}
