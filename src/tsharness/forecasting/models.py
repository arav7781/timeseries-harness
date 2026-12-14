"""Model registry (``ctx.models``) and the built-in model families.

Every model produces the same long output: ``unique_id, ds, model, yhat[, q10, q50, q90]``.

Families
--------
stats       statsforecast models, run in one batched call per group (fast, many series)
ml          one global gradient-boosting model (mlforecast) over all series with lags, calendar features and
            exogenous drivers (price, promo). Uses LightGBM if installed and loadable, else scikit-learn HistGB.
foundation  optional pretrained time-series foundation models (Chronos-2) — extra ``[foundation]``
custom      anything a plugin registers with a ``fit_predict`` callable
"""

from __future__ import annotations

import logging
import warnings
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any

import numpy as np
import pandas as pd

from tsharness.kernel.effects import Disposer

log = logging.getLogger("tsharness.models")

FitPredict = Callable[..., pd.DataFrame]  # (train, h, freq, season, X_future, quantiles) -> long frame


@dataclass
class ModelSpec:
    name: str
    family: str  # stats | ml | foundation | neural | custom
    description: str
    classes: tuple[str, ...]  # demand classes it is a candidate for
    native_intervals: bool = False
    uses_exog: bool = False
    factory: Callable[[int], Any] | None = None  # stats: season -> statsforecast model instance
    fit_predict: FitPredict | None = None  # ml/foundation/custom
    default: bool = True  # part of the default candidate set
    min_obs: int = 1
    meta: dict[str, Any] = field(default_factory=dict)


class ModelRegistry:
    def __init__(self) -> None:
        self._m: dict[str, ModelSpec] = {}

    def add(self, spec: ModelSpec) -> Disposer:
        self._m[spec.name] = spec

        def _off() -> None:
            if self._m.get(spec.name) is spec:
                del self._m[spec.name]

        return Disposer(_off, label=f"model:{spec.name}")

    def get(self, name: str) -> ModelSpec:
        if name not in self._m:
            raise KeyError(f"unknown model '{name}' (available: {sorted(self._m)})")
        return self._m[name]

    def list(self) -> list[ModelSpec]:
        return sorted(self._m.values(), key=lambda s: (s.family, s.name))

    def names(self) -> list[str]:
        return sorted(self._m)

    def candidates(self, demand_class: str) -> list[str]:
        return [s.name for s in self.list() if s.default and demand_class in s.classes]


# --- statsforecast -------------------------------------------------------------------------------------
REGULAR = ("smooth", "erratic")
SPARSE = ("intermittent", "lumpy")
ALL = ("smooth", "erratic", "intermittent", "lumpy", "short", "inactive")


def builtin_stats_models() -> list[ModelSpec]:
    from statsforecast import models as M

    def mstl(season: int) -> Any:
        return M.MSTL(season_length=season, trend_forecaster=M.AutoETS(model="ZZN"), alias="MSTL")

    return [
        ModelSpec("Naive", "stats", "Last observed value carried forward (benchmark)", ("short",) + REGULAR,
                  native_intervals=True, factory=lambda s: M.Naive(alias="Naive")),
        ModelSpec("SeasonalNaive", "stats", "Value from the same period last season (seasonal benchmark)", REGULAR + SPARSE,
                  native_intervals=True, factory=lambda s: M.SeasonalNaive(season_length=s, alias="SeasonalNaive"), min_obs=2),
        ModelSpec("WindowAverage", "stats", "Average of the last 4 periods", ("short",) + SPARSE,
                  factory=lambda s: M.WindowAverage(window_size=4, alias="WindowAverage")),
        ModelSpec("AutoETS", "stats", "Exponential smoothing (error/trend/season) with automatic selection", REGULAR,
                  native_intervals=True, factory=lambda s: M.AutoETS(season_length=s if s <= 24 else 1, alias="AutoETS"), min_obs=8),
        ModelSpec("AutoTheta", "stats", "Theta method with automatic decomposition (M3/M4 winner family)", REGULAR,
                  native_intervals=True, factory=lambda s: M.AutoTheta(season_length=s, alias="AutoTheta"), min_obs=8),
        ModelSpec("MSTL", "stats", "Seasonal-trend decomposition (Loess) + ETS trend — strong for long yearly seasonality",
                  ("smooth",), native_intervals=True, factory=mstl, min_obs=8),
        ModelSpec("AutoARIMA", "stats", "ARIMA with automatic order selection (slow for weekly seasonality)", REGULAR,
                  native_intervals=True, factory=lambda s: M.AutoARIMA(season_length=s if s <= 24 else 1, alias="AutoARIMA"),
                  default=False, min_obs=10),
        ModelSpec("CrostonOptimized", "stats", "Croston's method for intermittent demand (size / interval)", SPARSE,
                  factory=lambda s: M.CrostonOptimized(alias="CrostonOptimized")),
        ModelSpec("TSB", "stats", "Teunter–Syntetos–Babai: intermittent demand with obsolescence", SPARSE,
                  factory=lambda s: M.TSB(alpha_d=0.2, alpha_p=0.2, alias="TSB")),
        ModelSpec("ADIDA", "stats", "Aggregate–disaggregate intermittent demand approach", SPARSE,
                  factory=lambda s: M.ADIDA(alias="ADIDA")),
        ModelSpec("IMAPA", "stats", "Intermittent multiple aggregation prediction algorithm", SPARSE,
                  factory=lambda s: M.IMAPA(alias="IMAPA")),
    ]


def _levels(quantiles: list[float]) -> list[int]:
    return sorted({int(round((1 - 2 * min(q, 1 - q)) * 100)) for q in quantiles if abs(q - 0.5) > 1e-9})


def _stats_to_long(out: pd.DataFrame, names: list[str], quantiles: list[float]) -> pd.DataFrame:
    if "unique_id" not in out.columns:
        out = out.reset_index()
    parts = []
    for n in names:
        if n not in out.columns:
            continue
        p = pd.DataFrame({"unique_id": out["unique_id"].astype(str), "ds": out["ds"], "model": n, "yhat": out[n].astype(float)})
        for q in quantiles:
            col = f"q{int(round(q * 100))}"
            if abs(q - 0.5) < 1e-9:
                p[col] = p["yhat"]
                continue
            lvl = int(round((1 - 2 * min(q, 1 - q)) * 100))
            src = f"{n}-{'lo' if q < 0.5 else 'hi'}-{lvl}"
            p[col] = out[src].astype(float) if src in out.columns else np.nan
        parts.append(p)
    return pd.concat(parts, ignore_index=True) if parts else pd.DataFrame(columns=["unique_id", "ds", "model", "yhat"])


def run_stats(specs: list[ModelSpec], train: pd.DataFrame, h: int, freq: str, season: int, quantiles: list[float],
              n_jobs: int = 1) -> pd.DataFrame:
    """Batched statsforecast run with graceful degradation (per model, then per series, then Naive fallback)."""
    from statsforecast import StatsForecast

    base = train[["unique_id", "ds", "y"]].copy()
    base["y"] = base["y"].astype(float).fillna(0.0)
    results = []
    levels = _levels(quantiles)
    for group_native in (True, False):
        group = [s for s in specs if s.native_intervals == group_native]
        if not group:
            continue
        try:
            results.append(_stats_batch(StatsForecast, group, base, h, freq, season, levels if group_native else None, quantiles, n_jobs))
        except Exception as e:  # noqa: BLE001
            log.info("batched stats run failed (%s); retrying per model", e)
            for s in group:
                try:
                    results.append(_stats_batch(StatsForecast, [s], base, h, freq, season, levels if group_native else None, quantiles, n_jobs))
                except Exception as e2:  # noqa: BLE001
                    log.info("model %s failed in batch (%s); per-series fallback", s.name, e2)
                    results.append(_stats_per_series(StatsForecast, s, base, h, freq, season, levels if group_native else None, quantiles))
    return pd.concat(results, ignore_index=True) if results else pd.DataFrame()


def _stats_batch(SF: Any, group: list[ModelSpec], base: pd.DataFrame, h: int, freq: str, season: int,
                 levels: list[int] | None, quantiles: list[float], n_jobs: int) -> pd.DataFrame:
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        sf = SF(models=[s.factory(season) for s in group], freq=freq, n_jobs=n_jobs)
        out = sf.forecast(df=base, h=h, level=levels) if levels else sf.forecast(df=base, h=h)
    return _stats_to_long(out, [s.name for s in group], quantiles)


def _stats_per_series(SF: Any, s: ModelSpec, base: pd.DataFrame, h: int, freq: str, season: int,
                      levels: list[int] | None, quantiles: list[float]) -> pd.DataFrame:
    from statsforecast import models as M

    parts = []
    for uid, g in base.groupby("unique_id", sort=False):
        try:
            parts.append(_stats_batch(SF, [s], g, h, freq, season, levels, quantiles, 1))
        except Exception:  # noqa: BLE001
            fb = ModelSpec(s.name, "stats", "fallback", (), native_intervals=True, factory=lambda _s: M.Naive(alias=s.name))
            out = _stats_batch(SF, [fb], g, h, freq, season, _levels(quantiles), quantiles, 1)
            out["fallback"] = True
            parts.append(out)
    return pd.concat(parts, ignore_index=True) if parts else pd.DataFrame()


# --- global ML model ----------------------------------------------------------------------------------
def _week_of_year(dates: pd.DatetimeIndex) -> np.ndarray:
    return pd.DatetimeIndex(dates).isocalendar().week.to_numpy().astype(int)


def _month(dates: pd.DatetimeIndex) -> np.ndarray:
    return pd.DatetimeIndex(dates).month.to_numpy()


def _quarter(dates: pd.DatetimeIndex) -> np.ndarray:
    return pd.DatetimeIndex(dates).quarter.to_numpy()


def _regressor(n_estimators: int = 300) -> tuple[Any, str]:
    try:
        import lightgbm as lgb  # noqa: F401

        return lgb.LGBMRegressor(n_estimators=n_estimators, learning_rate=0.05, num_leaves=31, verbose=-1), "LightGBM"
    except Exception:  # noqa: BLE001 - ImportError or OSError (missing libomp on macOS)
        from sklearn.ensemble import HistGradientBoostingRegressor

        return HistGradientBoostingRegressor(max_iter=n_estimators, learning_rate=0.05, random_state=0), "HistGB"


def ml_fit_predict(train: pd.DataFrame, h: int, freq: str, season: int, X_future: pd.DataFrame | None,
                   quantiles: list[float], exog: list[str] | None = None) -> pd.DataFrame:
    from mlforecast import MLForecast
    from mlforecast.lag_transforms import RollingMean
    from mlforecast.target_transforms import LocalStandardScaler

    exog = [c for c in (exog or []) if c in train.columns and pd.api.types.is_numeric_dtype(train[c])]
    cols = ["unique_id", "ds", "y", *exog]
    d = train[cols].copy()
    d["y"] = d["y"].astype(float).fillna(0.0)
    for c in exog:
        d[c] = d[c].astype(float).fillna(0.0)
    # global model: drop constant series (scaler std=0) — they get a flat forecast below
    std = d.groupby("unique_id")["y"].transform("std").fillna(0)
    const_ids = d.loc[std == 0, "unique_id"].unique()
    d = d[~d["unique_id"].isin(const_ids)]
    min_len = int(d.groupby("unique_id").size().min()) if len(d) else 0
    lags = [lag for lag in (1, 2, 3, 4, 8, 13) if lag < min_len - 2]
    if season > 1 and min_len > season + 8:
        lags.append(season)
    date_feats: list[Any] = [_month, _quarter]
    if freq and freq.upper().startswith("W"):
        date_feats.append(_week_of_year)
    model, mname = _regressor()
    parts = []
    if len(d) and lags:
        fc = MLForecast(models={"GBM": model}, freq=freq, lags=lags,
                        lag_transforms={1: [RollingMean(window_size=4)], **({lags[-1]: [RollingMean(window_size=4)]} if len(lags) > 1 else {})},
                        date_features=date_feats, target_transforms=[LocalStandardScaler()])
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            fc.fit(d, static_features=[])
            X = None
            if exog:
                fut = fc.make_future_dataframe(h=h)
                if X_future is not None and all(c in X_future.columns for c in exog):
                    xf = X_future[["unique_id", "ds", *exog]].copy()
                    xf["unique_id"] = xf["unique_id"].astype(str)
                    X = fut.merge(xf, on=["unique_id", "ds"], how="left")
                else:
                    X = fut.copy()
                last = d.sort_values("ds").groupby("unique_id")[exog].last()
                for c in exog:
                    X[c] = X[c].astype(float) if c in X.columns else np.nan
                    X[c] = X[c].fillna(X["unique_id"].map(last[c]))
            pred = fc.predict(h=h, X_df=X) if exog else fc.predict(h=h)
        p = pd.DataFrame({"unique_id": pred["unique_id"].astype(str), "ds": pred["ds"], "model": "GBM", "yhat": pred["GBM"].astype(float)})
        parts.append(p)
    if len(const_ids):
        last = train[train["unique_id"].isin(const_ids)].sort_values("ds").groupby("unique_id").tail(1)
        off = pd.tseries.frequencies.to_offset(freq)
        rows = [{"unique_id": str(r.unique_id), "ds": r.ds + off * k, "model": "GBM", "yhat": float(r.y if pd.notna(r.y) else 0)}
                for r in last.itertuples() for k in range(1, h + 1)]
        parts.append(pd.DataFrame(rows))
    out = pd.concat(parts, ignore_index=True) if parts else pd.DataFrame(columns=["unique_id", "ds", "model", "yhat"])
    out.attrs["engine"] = mname
    return out


def builtin_ml_models() -> list[ModelSpec]:
    return [
        ModelSpec("GBM", "ml", "Global gradient-boosted trees over all series: lags, rolling means, calendar and "
                  "price/promo drivers (LightGBM if available, else scikit-learn HistGB)", REGULAR,
                  uses_exog=True, fit_predict=ml_fit_predict, min_obs=16),
    ]


# --- foundation models (optional) ----------------------------------------------------------------------
def chronos_fit_predict(train: pd.DataFrame, h: int, freq: str, season: int, X_future: pd.DataFrame | None,
                        quantiles: list[float], exog: list[str] | None = None, model_id: str = "amazon/chronos-2") -> pd.DataFrame:
    """Zero-shot Chronos-2 (``pip install 'tsharness[foundation]'``). Experimental: not exercised in CI."""
    from chronos import BaseChronosPipeline  # type: ignore[import-not-found]

    pipe = BaseChronosPipeline.from_pretrained(model_id)
    ctx_df = train[["unique_id", "ds", "y"]].copy()
    pred = pipe.predict_df(ctx_df, prediction_length=h, quantile_levels=quantiles, id_column="unique_id",
                           timestamp_column="ds", target="y")
    out = pd.DataFrame({"unique_id": pred["unique_id"].astype(str), "ds": pred["ds"] if "ds" in pred else pred["timestamp"],
                        "model": "Chronos2", "yhat": pred["predictions"].astype(float)})
    for q in quantiles:
        col = str(q)
        if col in pred.columns:
            out[f"q{int(round(q * 100))}"] = pred[col].astype(float)
    return out


def foundation_models() -> list[ModelSpec]:
    try:
        import chronos  # type: ignore[import-not-found]  # noqa: F401
    except Exception:  # noqa: BLE001
        return []
    return [ModelSpec("Chronos2", "foundation", "Amazon Chronos-2 pretrained foundation model (zero-shot, probabilistic)",
                      REGULAR + SPARSE, native_intervals=True, fit_predict=chronos_fit_predict, default=False, min_obs=8)]
