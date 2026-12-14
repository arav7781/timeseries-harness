"""Forecasting engine: route by demand class -> rolling-origin backtest -> per-series ensemble -> final forecast.

Honesty rules (all enforced in code):
* ensemble weights are fitted on the *earlier* backtest windows only and scored on the last window (holdout), so the
  reported ensemble accuracy is out-of-sample;
* the production forecast reuses weights from all windows; the future is never seen;
* prediction intervals come from the models (native) or from backtest residuals / naive volatility otherwise.
"""

from __future__ import annotations

import logging
import time
from dataclasses import dataclass, field
from typing import Any, Literal

import numpy as np
import pandas as pd
from pydantic import BaseModel, Field
from scipy import stats

from tsharness.forecasting.classify import classify_demand
from tsharness.forecasting.metrics import evaluate, leaderboard, scale_for_series
from tsharness.forecasting.models import ModelRegistry

log = logging.getLogger("tsharness.engine")


class ForecastConfig(BaseModel):
    h: int = Field(default=12, ge=1, description="Forecast horizon in periods")
    freq: str | None = None
    season: int | None = None
    quantiles: list[float] = Field(default_factory=lambda: [0.1, 0.5, 0.9])
    models: list[str] | None = Field(default=None, description="Restrict candidates (default: routed by demand class)")
    n_windows: int = Field(default=3, ge=1, le=10)
    step: int | None = None
    ensemble: Literal["weighted", "median", "best"] = "weighted"
    top_k: int = 3
    shrinkage: float = 0.2
    min_weight: float = 0.02
    max_weight: float = 0.8
    non_negative: bool = True
    exog: list[str] | None = None
    n_jobs: int = 1
    min_train: int = 8
    conformal: bool = Field(default=True, description="Calibrate intervals with backtest residuals (split-conformal)")


@dataclass
class BacktestResult:
    cv: pd.DataFrame
    per_series: pd.DataFrame
    leaderboard: pd.DataFrame
    holdout_leaderboard: pd.DataFrame
    weights: pd.DataFrame  # unique_id, model, weight (from all windows)
    classes: pd.DataFrame
    baseline: str
    timings: dict[str, float] = field(default_factory=dict)
    honest: bool = True


def qcols(quantiles: list[float]) -> list[str]:
    return [f"q{int(round(q * 100))}" for q in quantiles]


def model_plan(classes: pd.DataFrame, registry: ModelRegistry, models: list[str] | None, season: int) -> dict[str, list[str]]:
    plan: dict[str, list[str]] = {}
    for r in classes.itertuples():
        cands = registry.candidates(r.demand_class)
        if models:
            cands = [m for m in models if m in registry.names() and (r.demand_class in registry.get(m).classes or m in models)]
        base = "SeasonalNaive" if r.n_obs > season + 1 and r.demand_class not in ("short", "inactive") else "Naive"
        if base in registry.names() and base not in cands:
            cands = [*cands, base]
        for m in cands:
            if r.n_obs >= registry.get(m).min_obs:
                plan.setdefault(m, []).append(r.unique_id)
    return plan


def run_models(train: pd.DataFrame, h: int, freq: str, season: int, plan: dict[str, list[str]], registry: ModelRegistry,
               quantiles: list[float], X_future: pd.DataFrame | None, exog: list[str] | None, n_jobs: int = 1) -> pd.DataFrame:
    from tsharness.forecasting.models import run_stats

    outs = []
    stats_groups: dict[frozenset[str], list[Any]] = {}
    for name, ids in plan.items():
        spec = registry.get(name)
        if spec.family == "stats":
            stats_groups.setdefault(frozenset(ids), []).append(spec)
    for ids, specs in stats_groups.items():
        sub = train[train["unique_id"].isin(ids)]
        if len(sub):
            outs.append(run_stats(specs, sub, h, freq, season, quantiles, n_jobs))
    for name, ids in plan.items():
        spec = registry.get(name)
        if spec.family == "stats":
            continue
        sub = train[train["unique_id"].isin(ids)]
        if not len(sub):
            continue
        try:
            outs.append(spec.fit_predict(sub, h, freq, season, X_future, quantiles, exog))
        except Exception as e:  # noqa: BLE001
            log.warning("model %s failed: %s", name, e)
    if not outs:
        return pd.DataFrame(columns=["unique_id", "ds", "model", "yhat", *qcols(quantiles)])
    fc = pd.concat(outs, ignore_index=True)
    for c in qcols(quantiles):
        if c not in fc.columns:
            fc[c] = np.nan
    return fc


def fill_quantiles(fc: pd.DataFrame, train: pd.DataFrame, quantiles: list[float],
                   resid: dict[tuple[str, str], np.ndarray] | None = None, non_negative: bool = True) -> pd.DataFrame:
    """Fill missing quantiles (models without native intervals) and make all quantiles monotone and >= 0."""
    fc = fc.sort_values(["unique_id", "model", "ds"]).reset_index(drop=True)
    cols = qcols(quantiles)
    fc["step"] = fc.groupby(["unique_id", "model"]).cumcount() + 1
    vol = train.sort_values("ds").groupby("unique_id")["y"].apply(
        lambda s: float(np.nanstd(np.diff(s.to_numpy(dtype=float)))) if len(s) > 2 else float(np.nanstd(s)) or 1.0)
    need = fc[cols].isna().any(axis=1)
    if need.any():
        sub = fc[need]
        for (uid, model), idx in sub.groupby(["unique_id", "model"]).groups.items():
            r = resid.get((uid, model)) if resid else None
            yhat = fc.loc[idx, "yhat"].to_numpy()
            steps = fc.loc[idx, "step"].to_numpy()
            for c, q in zip(cols, quantiles):
                if abs(q - 0.5) < 1e-9:
                    fc.loc[idx, c] = yhat
                elif r is not None and len(r) >= 6:
                    fc.loc[idx, c] = yhat + np.quantile(r, q)
                else:
                    sigma = vol.get(uid, 1.0) or 1.0
                    fc.loc[idx, c] = yhat + stats.norm.ppf(q) * sigma * np.sqrt(steps)
    arr = np.sort(fc[cols].to_numpy(dtype=float), axis=1)
    if non_negative:
        arr = np.clip(arr, 0, None)
        fc["yhat"] = fc["yhat"].clip(lower=0)
    fc[cols] = arr
    return fc.drop(columns=["step"])


def conformalize(fc: pd.DataFrame, resid: dict[tuple[str, str], np.ndarray], quantiles: list[float],
                 min_resid: int = 6, non_negative: bool = True) -> pd.DataFrame:
    """Replace quantiles with yhat + empirical quantiles of past backtest errors (split-conformal style), per
    series and model, wherever enough residuals exist. Calibrates over/under-confident native intervals."""
    if not resid:
        return fc
    cols = qcols(quantiles)
    fc = fc.copy()
    for (uid, model), idx in fc.groupby(["unique_id", "model"]).groups.items():
        r = resid.get((uid, model))
        if r is None or len(r) < min_resid:
            continue
        yhat = fc.loc[idx, "yhat"].to_numpy()
        for c, q in zip(cols, quantiles):
            fc.loc[idx, c] = yhat if abs(q - 0.5) < 1e-9 else yhat + np.quantile(r, q)
    arr = np.sort(fc[cols].to_numpy(dtype=float), axis=1)
    fc[cols] = np.clip(arr, 0, None) if non_negative else arr
    return fc


def residuals_by(cv: pd.DataFrame) -> dict[tuple[str, str], np.ndarray]:
    out: dict[tuple[str, str], np.ndarray] = {}
    if cv is None or not len(cv):
        return out
    for (u, m), g in cv[cv["model"] != "Ensemble"].groupby(["unique_id", "model"]):
        out[(u, m)] = (g["y"] - g["yhat"]).to_numpy(dtype=float)
    return out


def _cutoff_positions(n: int, h: int, n_windows: int, step: int, min_train: int) -> list[int]:
    """Cutoff index (last training position) for each window, oldest first; windows without enough history dropped."""
    out = []
    for w in range(n_windows):
        test_end = n - 1 - (n_windows - 1 - w) * step
        cutoff = test_end - h
        if cutoff + 1 >= min_train:
            out.append(cutoff)
    return out


def compute_weights(per: pd.DataFrame, strategy: str, top_k: int, shrinkage: float, wmin: float, wmax: float) -> pd.DataFrame:
    m = per.groupby(["unique_id", "model"])["mase"].mean().reset_index()
    m = m[np.isfinite(m["mase"])]
    rows = []
    for uid, g in m.groupby("unique_id"):
        g = g.sort_values(["mase", "model"]).head(1 if strategy == "best" else top_k)
        if g.empty:
            continue
        if strategy == "best" or len(g) == 1 or strategy == "median":
            w = np.ones(len(g)) / len(g)
        else:
            inv = 1.0 / np.maximum(g["mase"].to_numpy(), 1e-6)
            w = inv / inv.sum()
            w = (1 - shrinkage) * w + shrinkage / len(w)
            w = np.clip(w, wmin, wmax)
            w = w / w.sum()
        for model, wt, ms in zip(g["model"], w, g["mase"]):
            rows.append({"unique_id": uid, "model": model, "weight": float(wt), "mase": float(ms)})
    return pd.DataFrame(rows, columns=["unique_id", "model", "weight", "mase"])


def combine(fc: pd.DataFrame, weights: pd.DataFrame, strategy: str, quantiles: list[float], name: str = "Ensemble") -> pd.DataFrame:
    cols = ["yhat", *qcols(quantiles)]
    d = fc.merge(weights[["unique_id", "model", "weight"]], on=["unique_id", "model"], how="inner")
    if d.empty:
        return pd.DataFrame(columns=["unique_id", "ds", "model", *cols])
    keys = ["unique_id", "ds"] + (["cutoff"] if "cutoff" in d.columns else [])
    if strategy == "median":
        out = d.groupby(keys)[cols].median().reset_index()
    else:
        for c in cols:
            d[c] = d[c] * d["weight"]
        out = d.groupby(keys)[cols + ["weight"]].sum().reset_index()
        for c in cols:
            out[c] = out[c] / out["weight"].replace(0, np.nan)
        out = out.drop(columns=["weight"])
    if "y" in fc.columns:
        ys = fc.drop_duplicates(keys)[keys + ["y"]]
        out = out.merge(ys, on=keys, how="left")
    out["model"] = name
    return out


def backtest(df: pd.DataFrame, cfg: ForecastConfig, registry: ModelRegistry, classes: pd.DataFrame | None = None) -> BacktestResult:
    from tsharness.data.schema import season_length

    t0 = time.time()
    freq = cfg.freq
    season = cfg.season or season_length(freq)
    step = cfg.step or cfg.h
    df = df.sort_values(["unique_id", "ds"]).reset_index(drop=True)
    classes = classes if classes is not None else classify_demand(df)
    plan = model_plan(classes, registry, cfg.models, season)
    df["_pos"] = df.groupby("unique_id").cumcount()
    n_by = df.groupby("unique_id").size()
    cut_by = {uid: _cutoff_positions(int(n), cfg.h, cfg.n_windows, step, cfg.min_train) for uid, n in n_by.items()}
    exog = cfg.exog or []
    cv_parts, scale_rows = [], []
    for w in range(cfg.n_windows):
        trains, tests = [], []
        for uid, g in df.groupby("unique_id", sort=False):
            cuts = cut_by[uid]
            offset = cfg.n_windows - len(cuts)  # windows dropped for short series are the oldest
            if w < offset:
                continue
            cpos = cuts[w - offset]
            tr = g[g["_pos"] <= cpos]
            te = g[(g["_pos"] > cpos) & (g["_pos"] <= cpos + cfg.h)]
            trains.append(tr)
            tests.append(te.assign(cutoff=tr["ds"].iloc[-1]))
            mae_s, mse_s = scale_for_series(tr["y"].to_numpy(dtype=float), season)
            scale_rows.append({"unique_id": uid, "cutoff": tr["ds"].iloc[-1], "mae_scale": mae_s, "mse_scale": mse_s})
        if not trains:
            continue
        train = pd.concat(trains)
        test = pd.concat(tests)
        Xf = test[["unique_id", "ds", *[c for c in exog if c in test.columns]]] if exog else None
        wplan = {m: [u for u in ids if u in set(train["unique_id"])] for m, ids in plan.items()}
        fc = run_models(train, cfg.h, freq, season, wplan, registry, cfg.quantiles, Xf, exog, cfg.n_jobs)
        fc = fill_quantiles(fc, train, cfg.quantiles, None, cfg.non_negative)
        fc["unique_id"] = fc["unique_id"].astype(str)
        if cfg.conformal and cv_parts:  # calibrate with errors from *earlier* windows only (no leakage)
            fc = conformalize(fc, residuals_by(pd.concat(cv_parts, ignore_index=True)), cfg.quantiles, non_negative=cfg.non_negative)
        merged = fc.merge(test[["unique_id", "ds", "y", "cutoff"]], on=["unique_id", "ds"], how="inner")
        merged["window"] = w
        cv_parts.append(merged)
    cv = pd.concat(cv_parts, ignore_index=True) if cv_parts else pd.DataFrame()
    scales = pd.DataFrame(scale_rows)
    t1 = time.time()
    per = evaluate(cv, scales)
    baseline = "SeasonalNaive" if "SeasonalNaive" in set(per["model"]) else "Naive"
    windows = sorted(cv["window"].unique()) if len(cv) else []
    honest = len(windows) >= 2
    sel = per[per["cutoff"].isin(cv.loc[cv["window"].isin(windows[:-1]), "cutoff"].unique())] if honest else per
    w_sel = compute_weights(sel, cfg.ensemble, cfg.top_k, cfg.shrinkage, cfg.min_weight, cfg.max_weight)
    last = cv[cv["window"] == windows[-1]] if windows else cv
    ens_last = combine(last, w_sel, cfg.ensemble, cfg.quantiles)
    hold = pd.concat([last, ens_last], ignore_index=True)
    per_hold = evaluate(hold[["unique_id", "ds", "cutoff", "model", "y", "yhat", *qcols(cfg.quantiles)]], scales)
    weights = compute_weights(per, cfg.ensemble, cfg.top_k, cfg.shrinkage, cfg.min_weight, cfg.max_weight)
    res = BacktestResult(
        cv=pd.concat([cv, combine(cv, weights, cfg.ensemble, cfg.quantiles)], ignore_index=True),
        per_series=per, leaderboard=leaderboard(per, baseline), holdout_leaderboard=leaderboard(per_hold, baseline),
        weights=weights, classes=classes, baseline=baseline,
        timings={"backtest_s": round(t1 - t0, 2), "total_s": round(time.time() - t0, 2)}, honest=honest,
    )
    return res


def final_forecast(df: pd.DataFrame, cfg: ForecastConfig, registry: ModelRegistry, weights: pd.DataFrame,
                   X_future: pd.DataFrame | None = None, cv: pd.DataFrame | None = None) -> pd.DataFrame:
    """Fit the selected models on full history and combine with the backtest weights."""
    from tsharness.data.schema import season_length

    season = cfg.season or season_length(cfg.freq)
    plan: dict[str, list[str]] = {}
    for r in weights.itertuples():
        plan.setdefault(r.model, []).append(r.unique_id)
    missing = sorted(set(df["unique_id"]) - set(weights["unique_id"]))
    if missing:  # series that could not be backtested -> naive/average
        fb = "WindowAverage" if "WindowAverage" in registry.names() else "Naive"
        plan.setdefault(fb, []).extend(missing)
    fc = run_models(df, cfg.h, cfg.freq, season, plan, registry, cfg.quantiles, X_future, cfg.exog or [], cfg.n_jobs)
    fc["unique_id"] = fc["unique_id"].astype(str)
    resid = residuals_by(cv) if cv is not None else {}
    fc = fill_quantiles(fc, df, cfg.quantiles, resid, cfg.non_negative)
    if cfg.conformal:
        fc = conformalize(fc, resid, cfg.quantiles, non_negative=cfg.non_negative)
    w = weights.copy()
    if missing:
        w = pd.concat([w, pd.DataFrame({"unique_id": missing, "model": fb, "weight": 1.0, "mase": np.nan})], ignore_index=True)
    ens = combine(fc, w, cfg.ensemble, cfg.quantiles)
    out = pd.concat([ens, fc], ignore_index=True)
    out["is_ensemble"] = out["model"] == "Ensemble"
    return out.sort_values(["unique_id", "model", "ds"]).reset_index(drop=True)
