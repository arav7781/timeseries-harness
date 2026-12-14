"""Demand anomaly detection: point outliers, level shifts and recent structural change.

- point outlier: robust z of the value against a centred rolling median, |z| >= z (promo periods excluded)
- level shift:   mean of the last ``recent`` periods vs the preceding ``window`` periods, measured in robust
                 standard deviations; persistent shifts mean the forecast baseline is stale
- trend break:   slope of the last 2·recent periods vs the slope of the history before (sign flip or 3× change)
"""

from __future__ import annotations

from typing import Any

import numpy as np
import pandas as pd

from tsharness.quality.checks.values import robust_resid_z

ANOMALY_DESCRIPTIONS = {
    "spike": "single-period value far above the local pattern (robust z-score)",
    "dip": "single-period value far below the local pattern",
    "level_shift_up": "the last few periods sit persistently above the previous level",
    "level_shift_down": "the last few periods sit persistently below the previous level",
    "trend_break": "the recent trend is statistically significant, material (≥40% change over the window) and unlike history",
    "possible_stockout": "sales dropped to zero where a high level was expected — likely an out-of-stock, not lost demand",
}


def detect_anomalies(df: pd.DataFrame, z: float = 5.0, window: int = 13, recent: int = 4, shift_sigma: float = 3.0,
                     promo_col: str | None = None, last_n: int | None = None) -> pd.DataFrame:
    d = df.sort_values(["unique_id", "ds"]).reset_index(drop=True)
    rows: list[dict[str, Any]] = []
    rz = robust_resid_z(d, window=9)
    med = d.groupby("unique_id")["y"].transform(lambda s: s.rolling(9, center=True, min_periods=3).median())
    mask = rz.abs() >= z
    if promo_col and promo_col in d.columns:
        mask &= ~(d[promo_col].fillna(0).astype(float) > 0)
    if last_n:
        cutoff = d.groupby("unique_id")["ds"].transform(lambda s: s.sort_values().iloc[-min(last_n, len(s))])
        mask &= d["ds"] >= cutoff
    for i in np.where(mask)[0]:
        r = d.iloc[i]
        kind = "spike" if rz.iloc[i] > 0 else ("possible_stockout" if r["y"] == 0 and med.iloc[i] >= 5 else "dip")
        rows.append({"unique_id": r["unique_id"], "ds": r["ds"], "kind": kind,
                     "value": float(r["y"]), "expected": float(med.iloc[i]), "score": round(float(rz.iloc[i]), 2)})
    for uid, g in d.groupby("unique_id", sort=False):
        y = g["y"].to_numpy(dtype=float)
        if len(y) < window + recent:
            continue
        prev, last = y[-(window + recent):-recent], y[-recent:]
        mad = np.median(np.abs(prev - np.median(prev))) * 1.4826
        sd = max(mad, np.std(prev) * 0.5, 0.05 * max(np.mean(np.abs(prev)), 1.0), 1e-9)
        shift = (np.mean(last) - np.mean(prev)) / sd
        if abs(shift) >= shift_sigma and (np.all(last > np.median(prev)) or np.all(last < np.median(prev))):
            rows.append({"unique_id": uid, "ds": g["ds"].iloc[-recent], "kind": "level_shift_up" if shift > 0 else "level_shift_down",
                         "value": round(float(np.mean(last)), 3), "expected": round(float(np.mean(prev)), 3), "score": round(float(shift), 2)})
        n2 = 3 * recent
        if len(y) >= 4 * n2:
            xr, yr = np.arange(n2, dtype=float), y[-n2:]
            s_r, b0 = np.polyfit(xr, yr, 1)
            resid = yr - (s_r * xr + b0)
            se = np.sqrt(max(resid.var(ddof=2), 1e-12) / max(((xr - xr.mean()) ** 2).sum(), 1e-12))
            t_stat = s_r / se if se > 0 else 0.0
            s_h = np.polyfit(np.arange(min(len(y) - n2, 104), dtype=float), y[-n2 - min(len(y) - n2, 104):-n2], 1)[0]
            level = max(float(np.mean(np.abs(yr))), 1e-9)
            material = abs(s_r) * n2 / level >= 0.4
            differs = np.sign(s_r) != np.sign(s_h) or abs(s_r) > 3 * abs(s_h)
            if abs(t_stat) >= 4 and material and differs:
                rows.append({"unique_id": uid, "ds": g["ds"].iloc[-n2], "kind": "trend_break", "value": round(float(s_r), 4),
                             "expected": round(float(s_h), 4), "score": round(float(t_stat), 2)})
    out = pd.DataFrame(rows, columns=["unique_id", "ds", "kind", "value", "expected", "score"])
    return out.sort_values(["kind", "score"], key=lambda s: s.abs() if s.name == "score" else s, ascending=[True, False]).reset_index(drop=True)
