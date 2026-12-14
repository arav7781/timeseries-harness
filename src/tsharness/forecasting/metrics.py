"""Forecast accuracy metrics (computed in code, never by the LLM).

MASE  mean absolute error scaled by the in-sample seasonal-naive MAE (< 1 beats seasonal naive)
RMSSE root mean squared scaled error (M5 competition metric)
WAPE  sum|error| / sum|actual| (volume-weighted, robust to zeros)
Bias  sum(forecast - actual) / sum(actual) (+ = over-forecast)
SQL   scaled quantile (pinball) loss averaged over the quantiles (probabilistic accuracy, CRPS proxy)
Coverage share of actuals inside the [lowest, highest] quantile interval
"""

from __future__ import annotations

import numpy as np
import pandas as pd

METRIC_DESCRIPTIONS = {
    "mase": "Mean Absolute Scaled Error: error relative to a seasonal-naive forecast (below 1 = better than naive)",
    "rmsse": "Root Mean Squared Scaled Error (the M5 competition metric); penalises large misses",
    "wape": "Weighted Absolute Percentage Error: total absolute error / total demand",
    "bias": "Forecast bias: total (forecast - actual) / total actual; positive means over-forecasting",
    "sql": "Scaled quantile (pinball) loss over the prediction quantiles; probabilistic accuracy",
    "coverage": "Share of actuals that fell inside the prediction interval",
}


def scale_for_series(y: np.ndarray, season: int) -> tuple[float, float]:
    """(MAE scale, MSE scale) from the training history: seasonal-naive errors, falling back to lag-1, then mean."""
    y = y[np.isfinite(y)]
    for m in (season, 1):
        if m >= 1 and len(y) > m:
            d = y[m:] - y[:-m]
            mae, mse = float(np.mean(np.abs(d))), float(np.mean(d**2))
            if mae > 0:
                return mae, mse
    s = float(np.mean(np.abs(y))) if len(y) else 1.0
    return (s if s > 0 else 1.0), (s * s if s > 0 else 1.0)


def pinball(y: np.ndarray, q_pred: np.ndarray, q: float) -> np.ndarray:
    diff = y - q_pred
    return np.maximum(q * diff, (q - 1) * diff)


def quantile_cols(df: pd.DataFrame) -> list[tuple[str, float]]:
    out = []
    for c in df.columns:
        if isinstance(c, str) and c.startswith("q") and c[1:].isdigit():
            out.append((c, int(c[1:]) / 100.0))
    return sorted(out, key=lambda t: t[1])


def evaluate(cv: pd.DataFrame, scales: pd.DataFrame) -> pd.DataFrame:
    """Per (unique_id, model, cutoff) metrics. ``cv`` needs unique_id, cutoff, model, y, yhat (+ q.. columns);
    ``scales`` needs unique_id, cutoff, mae_scale, mse_scale."""
    d = cv.merge(scales, on=["unique_id", "cutoff"], how="left")
    d["err"] = d["yhat"] - d["y"]
    d["abs_err"] = d["err"].abs()
    qcols = quantile_cols(d)
    if qcols:
        pl = np.zeros(len(d))
        for c, q in qcols:
            pl += pinball(d["y"].to_numpy(), d[c].to_numpy(), q)
        d["pinball"] = pl / len(qcols)
        lo, hi = qcols[0][0], qcols[-1][0]
        d["covered"] = ((d["y"] >= d[lo]) & (d["y"] <= d[hi])).astype(float)
    g = d.groupby(["unique_id", "model", "cutoff"], sort=False)
    out = g.agg(
        mae=("abs_err", "mean"), mse=("err", lambda e: float(np.mean(e**2))), sum_abs=("abs_err", "sum"),
        sum_err=("err", "sum"), sum_y=("y", lambda v: float(np.sum(np.abs(v)))), mae_scale=("mae_scale", "first"),
        mse_scale=("mse_scale", "first"), n=("y", "size"),
        **({"pinball": ("pinball", "mean"), "coverage": ("covered", "mean")} if qcols else {}),
    ).reset_index()
    out["mase"] = out["mae"] / out["mae_scale"]
    out["rmsse"] = np.sqrt(out["mse"] / out["mse_scale"])
    if qcols:
        out["sql"] = out["pinball"] / out["mae_scale"]
    return out


def leaderboard(per: pd.DataFrame, baseline: str | None = None) -> pd.DataFrame:
    """Aggregate per-series metrics into one row per model (mean MASE/RMSSE, volume-weighted WAPE and bias)."""
    agg = per.groupby("model").agg(
        series=("unique_id", "nunique"), mase=("mase", "mean"), median_mase=("mase", "median"), rmsse=("rmsse", "mean"),
        sum_abs=("sum_abs", "sum"), sum_err=("sum_err", "sum"), sum_y=("sum_y", "sum"),
        **({"sql": ("sql", "mean"), "coverage": ("coverage", "mean")} if "sql" in per.columns else {}),
    )
    agg["wape"] = agg["sum_abs"] / agg["sum_y"].replace(0, np.nan)
    agg["bias"] = agg["sum_err"] / agg["sum_y"].replace(0, np.nan)
    agg = agg.drop(columns=["sum_abs", "sum_err", "sum_y"]).sort_values("mase")
    if baseline and baseline in agg.index:
        agg["mase_vs_baseline"] = agg["mase"] / agg.loc[baseline, "mase"]
    agg["rank"] = np.arange(1, len(agg) + 1)
    return agg.reset_index().round(4)
