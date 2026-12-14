"""What-if scenarios on top of a baseline forecast.

Levers (each can target a subset of series via a filter on hierarchy columns, and a period window):
  demand_shock   multiply demand by (1 + pct)                                   e.g. competitor exit +15%
  price_change   demand × (1 + pct) ** elasticity; elasticity estimated from history (log-log, series fixed effects)
  promo          demand × promo lift (estimated from history: promo vs non-promo weeks)
  lead_time      add periods to supplier lead time (affects safety stock and orders, not demand)
  service_level  change the target service level
The scenario forecast is then pushed through the same inventory policy, and compared against the baseline.
"""

from __future__ import annotations

from typing import Any, Literal

import numpy as np
import pandas as pd
from pydantic import BaseModel, Field

PRIOR_ELASTICITY = -1.0   # typical own-price elasticity for grocery/consumables (literature range roughly -0.5 … -1.5)


class Lever(BaseModel):
    type: Literal["demand_shock", "price_change", "promo", "lead_time", "service_level"]
    value: float = Field(description="pct as a fraction for demand_shock/price_change (0.1 = +10%); periods for lead_time; "
                                     "target for service_level; ignored for promo unless used as a lift override")
    filter: dict[str, list[str]] = Field(default_factory=dict, description="column -> allowed values, e.g. {region: [North]}")
    start: str | None = None
    end: str | None = None
    elasticity: float | None = None


class Scenario(BaseModel):
    name: str
    description: str = ""
    levers: list[Lever]


def estimate_elasticity(df: pd.DataFrame, price_col: str, promo_col: str | None = None) -> dict[str, Any]:
    """Log-log regression with two-way fixed effects (series and period; alternating demeaning), so shared trends,
    seasonality and inflation do not masquerade as price response. Promo weeks are controlled for when available.
    Returns elasticity clipped to [-5, 0]."""
    cols = ["unique_id", "ds", "y", price_col] + ([promo_col] if promo_col and promo_col in df.columns else [])
    d = df[(df["y"] > 0) & (df[price_col] > 0)][cols].copy()
    if len(d) < 50:
        return {"elasticity": -1.5, "method": "default (insufficient data)", "n": int(len(d))}
    d["ly"], d["lp"] = np.log(d["y"]), np.log(d[price_col])
    for _ in range(8):
        for key in ("unique_id", "ds"):
            d[["ly", "lp"]] = d[["ly", "lp"]] - d.groupby(key)[["ly", "lp"]].transform("mean")
    var = float((d["lp"] ** 2).sum())
    if var < 1e-8:
        return {"elasticity": -1.5, "method": "default (no price variation)", "n": int(len(d))}
    b = float((d["lp"] * d["ly"]).sum() / var)
    share_varying = float((df.groupby("unique_id")[price_col].nunique() > 1).mean())
    resid = d["ly"] - b * d["lp"]
    se = float(np.sqrt(resid.var() / var)) if var > 0 else float("inf")
    base = {"n": int(len(d)), "raw": round(b, 3), "std_error": round(se, 3), "series_with_price_variation": round(share_varying, 3)}
    if b >= -0.05 or b - 2 * se > -0.05 or share_varying < 0.2:
        why = ("not negative" if b >= -0.05 else "not significantly negative" if b - 2 * se > -0.05 else "too little price variation")
        return {"elasticity": PRIOR_ELASTICITY, "method": f"prior {PRIOR_ELASTICITY} (estimate {b:+.2f} ± {2 * se:.2f} is {why} — "
                                                          "history cannot identify the price response; override with elasticity=...)", **base}
    return {"elasticity": float(np.clip(b, -5, 0)), "method": "log-log, series + period fixed effects", **base}


def estimate_promo_lift(df: pd.DataFrame, promo_col: str) -> dict[str, Any]:
    d = df[["unique_id", "y", promo_col]].copy()
    d["p"] = d[promo_col].fillna(0).astype(float) > 0
    m = d.groupby(["unique_id", "p"])["y"].mean().unstack()
    if True not in m.columns or False not in m.columns:
        return {"lift": 1.2, "method": "default (no promo history)"}
    r = (m[True] / m[False].replace(0, np.nan)).replace([np.inf, -np.inf], np.nan).dropna()
    if r.empty:
        return {"lift": 1.2, "method": "default"}
    return {"lift": round(float(np.clip(r.median(), 1.0, 5.0)), 3), "method": "median promo/non-promo ratio", "series": int(len(r)),
            "by_series": {k: round(float(v), 3) for k, v in r.clip(1, 5).items()}}


def _mask(fc: pd.DataFrame, keys: pd.DataFrame | None, lever: Lever) -> pd.Series:
    m = pd.Series(True, index=fc.index)
    if lever.filter:
        if keys is None:
            raise ValueError("filters need the dataset id columns")
        ok = keys.copy()
        for col, vals in lever.filter.items():
            if col not in ok.columns:
                raise ValueError(f"filter column {col!r} not in dataset (have {list(ok.columns)})")
            ok = ok[ok[col].astype(str).isin([str(v) for v in vals])]
        m &= fc["unique_id"].isin(set(ok["unique_id"]))
    if lever.start:
        m &= fc["ds"] >= pd.Timestamp(lever.start)
    if lever.end:
        m &= fc["ds"] <= pd.Timestamp(lever.end)
    return m


def apply_scenario(fc: pd.DataFrame, scenario: Scenario, history: pd.DataFrame, keys: pd.DataFrame | None,
                   price_col: str | None, promo_col: str | None) -> tuple[pd.DataFrame, dict[str, Any]]:
    """Return (scenario forecast, inventory overrides + assumptions)."""
    out = fc.copy()
    vcols = [c for c in out.columns if c == "yhat" or (c.startswith("q") and c[1:].isdigit())]
    assumptions: list[dict[str, Any]] = []
    overrides: dict[str, Any] = {"lead_time_add": 0.0, "lead_time_ids": None, "service_level": None}
    for lv in scenario.levers:
        m = _mask(out, keys, lv)
        n_series = int(out.loc[m, "unique_id"].nunique())
        if lv.type == "demand_shock":
            out.loc[m, vcols] *= 1 + lv.value
            assumptions.append({"lever": "demand_shock", "multiplier": round(1 + lv.value, 4), "series": n_series})
        elif lv.type == "price_change":
            if lv.elasticity is not None:
                el = {"elasticity": lv.elasticity, "method": "user"}
            elif price_col and price_col in history.columns:
                el = estimate_elasticity(history, price_col, promo_col)
            else:
                el = {"elasticity": -1.5, "method": "default (no price column)"}
            mult = (1 + lv.value) ** el["elasticity"]
            out.loc[m, vcols] *= mult
            assumptions.append({"lever": "price_change", "price_change_pct": lv.value * 100, "elasticity": round(el["elasticity"], 3),
                                "elasticity_method": el["method"], "demand_multiplier": round(mult, 4), "series": n_series})
        elif lv.type == "promo":
            if lv.value and lv.value > 1:
                lift = {"lift": lv.value, "method": "user"}
            elif promo_col and promo_col in history.columns:
                lift = estimate_promo_lift(history, promo_col)
            else:
                lift = {"lift": 1.2, "method": "default (no promo column)"}
            out.loc[m, vcols] *= lift["lift"]
            assumptions.append({"lever": "promo", "lift": lift["lift"], "lift_method": lift["method"], "series": n_series,
                                "periods": int(out.loc[m, "ds"].nunique())})
        elif lv.type == "lead_time":
            overrides["lead_time_add"] += lv.value
            overrides["lead_time_ids"] = sorted(set(out.loc[m, "unique_id"])) if lv.filter else None
            assumptions.append({"lever": "lead_time", "added_periods": lv.value, "series": n_series})
        elif lv.type == "service_level":
            overrides["service_level"] = lv.value
            assumptions.append({"lever": "service_level", "target": lv.value})
    return out, {"assumptions": assumptions, "overrides": overrides}


def compare(base_fc: pd.DataFrame, scen_fc: pd.DataFrame, base_pol: pd.DataFrame, scen_pol: pd.DataFrame,
            price: pd.Series | None = None) -> dict[str, Any]:
    def tot(f: pd.DataFrame) -> float:
        return float(f["yhat"].sum())
    res: dict[str, Any] = {
        "demand_units": {"baseline": round(tot(base_fc), 1), "scenario": round(tot(scen_fc), 1)},
        "safety_stock_units": {"baseline": round(float(base_pol["safety_stock"].sum()), 1), "scenario": round(float(scen_pol["safety_stock"].sum()), 1)},
        "recommended_order_units": {"baseline": round(float(base_pol["recommended_order"].sum()), 1),
                                    "scenario": round(float(scen_pol["recommended_order"].sum()), 1)},
        "order_value": {"baseline": round(float(base_pol["order_value"].sum()), 2), "scenario": round(float(scen_pol["order_value"].sum()), 2)},
        "stockout_risk_series": {"baseline": int((base_pol["status"] == "stockout_risk").sum()),
                                 "scenario": int((scen_pol["status"] == "stockout_risk").sum())},
    }
    if price is not None:
        rb = float((base_fc["yhat"] * base_fc["unique_id"].map(price).fillna(0)).sum())
        rs = float((scen_fc["yhat"] * scen_fc["unique_id"].map(price).fillna(0)).sum())
        res["revenue"] = {"baseline": round(rb, 2), "scenario": round(rs, 2)}
    for v in res.values():
        b, s = v["baseline"], v["scenario"]
        v["delta"] = round(s - b, 2)
        v["delta_pct"] = round((s / b - 1) * 100, 2) if b else None
    return res
