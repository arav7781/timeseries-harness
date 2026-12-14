"""Cold-start forecasting for new items from analogs ("like-for-like" SKUs).

1. Similarity: categorical attributes (category, brand, ...) must match or score; numeric attributes (price, pack)
   contribute by relative distance. Top-k analogs with history are chosen.
2. Launch curve: each analog's first ``h`` periods of sales (from its first non-zero period), optionally scaled by
   the price ratio with the elasticity; the new item's forecast is the similarity-weighted mean, with q10/q90 from
   the analog spread. If analogs have no launch history in the data, their recent average level is used.
"""

from __future__ import annotations

from typing import Any

import numpy as np
import pandas as pd


def find_analogs(master: pd.DataFrame, key: str, attrs: dict[str, Any], k: int = 5, exclude: list[str] | None = None,
                 candidates: set[str] | None = None) -> pd.DataFrame:
    m = master.drop_duplicates(key).copy()
    if exclude:
        m = m[~m[key].isin(exclude)]
    if candidates is not None:
        m = m[m[key].isin(candidates)]
    score = pd.Series(0.0, index=m.index)
    weight = 0.0
    for col, val in attrs.items():
        if col not in m.columns or val is None:
            continue
        if pd.api.types.is_numeric_dtype(m[col]) and isinstance(val, (int, float)):
            rel = (m[col].astype(float) - float(val)).abs() / max(abs(float(val)), 1e-9)
            score += np.exp(-rel.fillna(10))
        else:
            score += (m[col].astype(str) == str(val)).astype(float) * 2
            weight += 1
        weight += 1
    m["similarity"] = (score / max(weight, 1)).round(4)
    return m.sort_values("similarity", ascending=False).head(k)


def coldstart_forecast(df: pd.DataFrame, analogs: pd.DataFrame, key: str, new_id: str, h: int, start: pd.Timestamp,
                       freq: str, price_ratio: dict[str, float] | None = None, elasticity: float = -1.5,
                       launch_curve: bool = True, scale: float = 1.0) -> tuple[pd.DataFrame, dict[str, Any]]:
    """``df`` canonical dataset with the ``key`` column (e.g. sku). Aggregates analog demand across locations unless
    the new item is per-location (caller can pre-filter ``df``)."""
    curves, wts, used = [], [], []
    for r in analogs.itertuples():
        a = df[df[key] == getattr(r, key)].groupby("ds")["y"].sum().sort_index()
        if a.empty:
            continue
        nz = np.where(a.to_numpy() > 0)[0]
        if len(nz) == 0:
            continue
        ser = a.to_numpy(dtype=float)
        if launch_curve and len(ser) - nz[0] >= h and nz[0] > 0:
            c = ser[nz[0]: nz[0] + h]
            mode = "launch"
        else:
            lvl = ser[-min(13, len(ser)):].mean()
            c = np.full(h, lvl)
            mode = "recent_level"
        if price_ratio and getattr(r, key) in price_ratio:
            c = c * price_ratio[getattr(r, key)] ** elasticity
        curves.append(c * scale)
        wts.append(max(float(r.similarity), 1e-3))
        used.append({"analog": getattr(r, key), "similarity": float(r.similarity), "mode": mode, "mean": round(float(c.mean()), 2)})
    if not curves:
        raise ValueError("no analog with history found")
    C, w = np.vstack(curves), np.array(wts) / np.sum(wts)
    mean = (C * w[:, None]).sum(0)
    lo = np.quantile(C, 0.1, axis=0) if len(C) > 1 else mean * 0.6
    hi = np.quantile(C, 0.9, axis=0) if len(C) > 1 else mean * 1.4
    lo, hi = np.minimum(lo, mean * 0.8), np.maximum(hi, mean * 1.2)
    ds = pd.date_range(start, periods=h, freq=freq)
    fc = pd.DataFrame({"unique_id": new_id, "ds": ds, "model": "Ensemble", "yhat": mean.round(3), "q10": lo.round(3),
                       "q50": mean.round(3), "q90": hi.round(3), "is_ensemble": True})
    return fc, {"analogs": used, "total": round(float(mean.sum()), 1)}
