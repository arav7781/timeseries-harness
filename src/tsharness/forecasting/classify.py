"""Demand classification (Syntetos–Boylan ADI/CV²) used to route series to suitable model families.

ADI  = average inter-demand interval = periods / non-zero periods
CV²  = squared coefficient of variation of the non-zero demand sizes
smooth (ADI<1.32, CV²<0.49) · erratic (ADI<1.32, CV²>=0.49) · intermittent (ADI>=1.32, CV²<0.49) · lumpy (both high)
plus ``short`` (too little history) and ``inactive`` (no demand in the recent window).
"""

from __future__ import annotations

import numpy as np
import pandas as pd

CLASS_DESCRIPTIONS = {
    "smooth": "regular demand with low size variability — statistical/ML models work well",
    "erratic": "regular timing but highly variable sizes — robust models, wider intervals",
    "intermittent": "many zero periods, stable sizes — Croston/TSB/ADIDA style models",
    "lumpy": "many zeros and highly variable sizes — hardest to forecast; intermittent models + safety stock",
    "short": "too little history — naive/average or cold-start analog forecasts",
    "inactive": "no demand in the recent window — forecast zero / review lifecycle",
}


def classify_demand(df: pd.DataFrame, *, min_obs: int = 13, inactive_window: int = 13) -> pd.DataFrame:
    rows = []
    for uid, g in df.sort_values("ds").groupby("unique_id", sort=False):
        y = g["y"].fillna(0).to_numpy(dtype=float)
        n = len(y)
        nz = y[y > 0]
        adi = n / max(len(nz), 1)
        cv2 = float((nz.std() / nz.mean()) ** 2) if len(nz) > 1 and nz.mean() > 0 else 0.0
        if n < min_obs:
            cls = "short"
        elif y[-inactive_window:].sum() == 0:
            cls = "inactive"
        elif adi < 1.32:
            cls = "smooth" if cv2 < 0.49 else "erratic"
        else:
            cls = "intermittent" if cv2 < 0.49 else "lumpy"
        rows.append({
            "unique_id": uid, "n_obs": n, "adi": round(float(adi), 3), "cv2": round(cv2, 3),
            "zero_share": round(float((y == 0).mean()), 3), "mean": round(float(y.mean()), 3),
            "total": float(y.sum()), "demand_class": cls,
        })
    return pd.DataFrame(rows)


def class_summary(cl: pd.DataFrame) -> dict[str, dict[str, float]]:
    out = {}
    tot = cl["total"].sum() or 1.0
    for c, g in cl.groupby("demand_class"):
        out[str(c)] = {"series": int(len(g)), "volume_share": round(float(g["total"].sum() / tot), 4),
                       "meaning": CLASS_DESCRIPTIONS.get(str(c), "")}
    return out


def is_regular(cls: str) -> bool:
    return cls in ("smooth", "erratic")


__all__ = ["classify_demand", "class_summary", "CLASS_DESCRIPTIONS", "is_regular", "np"]
