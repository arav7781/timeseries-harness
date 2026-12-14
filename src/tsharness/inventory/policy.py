"""Inventory policy from probabilistic forecasts.

For each series (SKU × location):
  μ_d, σ_d       mean / std-dev of demand per period from the forecast (σ from the q10–q90 spread)
  P = L + R      protection interval: lead time + review period
  σ_P            = sqrt(P·σ_d² + μ_d²·σ_L²)   (demand and lead-time uncertainty)
  Safety stock   cycle service level α:  SS = z_α · σ_P
                 fill rate β:            solve σ_P · G(k) = (1-β)·Q for k (G = standard normal loss), SS = k · σ_P
  Reorder point  ROP = μ_L + SS_L         (continuous review, order EOQ when position <= ROP)
  Order-up-to    S   = μ_P + SS           (periodic review every R periods, order S − position)
  EOQ            = sqrt(2·D·K / (h·c))    (annual demand D, order cost K, holding rate h, unit cost c)
Recommended order = S − (on hand + on order), rounded up to the pack size and at least the MOQ.
"""

from __future__ import annotations

from typing import Any, Literal

import numpy as np
import pandas as pd
from pydantic import BaseModel, Field
from scipy import optimize, stats

from tsharness.data.schema import periods_per_year

POLICY_DESCRIPTIONS = {
    "mu_d": "average forecast demand per period over the protection interval",
    "sigma_d": "forecast uncertainty per period (from the prediction interval)",
    "safety_stock": "buffer that protects the service level against demand and lead-time uncertainty",
    "reorder_point": "order when inventory position falls to this level (continuous review)",
    "order_up_to": "target inventory position after ordering (periodic review)",
    "eoq": "economic order quantity balancing ordering and holding cost",
    "recommended_order": "units to order now (pack-size rounded, MOQ respected)",
    "weeks_of_cover": "periods current stock lasts at forecast demand",
    "projected_stockout": "first period where projected on-hand (no new orders) goes negative",
}


class InventoryParams(BaseModel):
    service_level: float = Field(default=0.95, gt=0.5, lt=0.9999)
    service_type: Literal["cycle", "fill_rate"] = "cycle"
    review_period: float = Field(default=1.0, description="R, periods between reviews")
    lead_time: float = Field(default=2.0, description="Default lead time (periods) when the master has none")
    lead_time_std: float = 0.0
    holding_rate: float = Field(default=0.25, description="Annual holding cost as a share of unit cost")
    order_cost: float = Field(default=50.0, description="Fixed cost per order (K)")
    unit_cost: float = 1.0
    overstock_periods: float = 26.0


def _loss(k: float) -> float:
    return float(stats.norm.pdf(k) - k * (1 - stats.norm.cdf(k)))


def safety_factor(service_level: float, service_type: str, sigma_p: float, q: float) -> float:
    if service_type == "cycle" or sigma_p <= 0:
        return float(stats.norm.ppf(service_level))
    target = (1 - service_level) * q / sigma_p
    try:
        return float(optimize.brentq(lambda k: _loss(k) - target, -4, 8))
    except ValueError:
        return -4.0 if _loss(-4) < target else 8.0


def _sum_periods(vals: np.ndarray, p: float) -> float:
    """Sum of the first ``p`` (fractional) periods; extends with the mean if the horizon is shorter."""
    n = int(np.floor(p))
    frac = p - n
    ext = np.concatenate([vals, np.full(max(0, n + 2 - len(vals)), vals.mean() if len(vals) else 0.0)])
    return float(ext[:n].sum() + frac * ext[n])


def compute_policy(fc: pd.DataFrame, freq: str | None, params: InventoryParams, item_params: pd.DataFrame | None = None,
                   positions: pd.DataFrame | None = None) -> pd.DataFrame:
    """``fc``: Ensemble forecast (unique_id, ds, yhat, q10.., q90..). ``item_params`` per unique_id may override
    lead_time, lead_time_std, unit_cost, moq, pack_size, service_level, order_cost. ``positions``: unique_id, on_hand, on_order."""
    ppy = periods_per_year(freq)
    qc = sorted([c for c in fc.columns if c.startswith("q") and c[1:].isdigit()], key=lambda c: int(c[1:]))
    ip = item_params.set_index("unique_id") if item_params is not None and len(item_params) else pd.DataFrame()
    pos = positions.set_index("unique_id") if positions is not None and len(positions) else pd.DataFrame()
    rows = []
    for uid, g in fc.sort_values("ds").groupby("unique_id"):
        def p(name: str, default: float) -> float:
            if uid in ip.index and name in ip.columns and pd.notna(ip.at[uid, name]):
                return float(ip.at[uid, name])
            return float(default)

        L, sL = p("lead_time", params.lead_time), p("lead_time_std", params.lead_time_std)
        R = params.review_period
        alpha = p("service_level", params.service_level)
        c, K = p("unit_cost", params.unit_cost), p("order_cost", params.order_cost)
        moq, pack = p("moq", 0), max(1.0, p("pack_size", 1))
        yhat = g["yhat"].to_numpy(dtype=float)
        P = L + R
        n_p = max(1, int(np.ceil(P)))
        mu_d = float(yhat[:n_p].mean()) if len(yhat) else 0.0
        if len(qc) >= 2:
            z_span = stats.norm.ppf(int(qc[-1][1:]) / 100) - stats.norm.ppf(int(qc[0][1:]) / 100)
            spread = (g[qc[-1]].to_numpy(dtype=float) - g[qc[0]].to_numpy(dtype=float))[:n_p]
            sigma_d = float(np.mean(spread) / z_span) if z_span > 0 else 0.3 * mu_d
        else:
            sigma_d = 0.3 * mu_d
        mu_P, mu_L = _sum_periods(yhat, P), _sum_periods(yhat, L)
        sigma_P = float(np.sqrt(P * sigma_d**2 + mu_d**2 * sL**2))
        sigma_L = float(np.sqrt(L * sigma_d**2 + mu_d**2 * sL**2))
        annual = mu_d * ppy
        hc = max(params.holding_rate * c, 1e-9)
        eoq = float(np.sqrt(2 * annual * K / hc)) if annual > 0 else 0.0
        q_cycle = max(eoq, R * mu_d)
        k = safety_factor(alpha, params.service_type, sigma_P, q_cycle)
        ss = max(0.0, k * sigma_P)
        ss_L = max(0.0, safety_factor(alpha, params.service_type, sigma_L, q_cycle) * sigma_L)
        S = mu_P + ss
        rop = mu_L + ss_L
        on_hand = float(pos.at[uid, "on_hand"]) if uid in pos.index and "on_hand" in pos.columns and pd.notna(pos.at[uid, "on_hand"]) else np.nan
        on_order = float(pos.at[uid, "on_order"]) if uid in pos.index and "on_order" in pos.columns and pd.notna(pos.at[uid, "on_order"]) else 0.0
        inv_pos = (on_hand if np.isfinite(on_hand) else 0.0) + on_order
        raw = max(0.0, S - inv_pos)
        order = float(np.ceil(raw / pack) * pack) if raw > 0 else 0.0
        if 0 < order < moq:
            order = float(np.ceil(moq / pack) * pack)
        stockout_date, cover = None, None
        if np.isfinite(on_hand):
            proj = on_hand + on_order - np.cumsum(yhat)
            neg = np.where(proj < 0)[0]
            stockout_date = str(pd.Timestamp(g["ds"].iloc[neg[0]]).date()) if len(neg) else None
            cover = round(on_hand / mu_d, 2) if mu_d > 0 else None
        status = "ok"
        if stockout_date is not None and len(neg) and neg[0] < np.ceil(L):
            status = "stockout_risk"
        elif inv_pos <= rop:
            status = "reorder_now"
        elif cover is not None and cover > params.overstock_periods:
            status = "overstock"
        rows.append({
            "unique_id": uid, "mu_d": round(mu_d, 3), "sigma_d": round(sigma_d, 3), "lead_time": L, "lead_time_std": sL,
            "review_period": R, "service_level": alpha, "service_type": params.service_type, "safety_factor": round(k, 3),
            "safety_stock": round(ss, 2), "reorder_point": round(rop, 2), "order_up_to": round(S, 2), "eoq": round(eoq, 2),
            "on_hand": on_hand if np.isfinite(on_hand) else None, "on_order": on_order, "inventory_position": round(inv_pos, 2),
            "recommended_order": order, "pack_size": pack, "moq": moq, "unit_cost": c,
            "order_value": round(order * c, 2), "ss_holding_cost_per_year": round(ss * hc, 2),
            "weeks_of_cover": cover, "projected_stockout": stockout_date, "status": status,
        })
    return pd.DataFrame(rows)


def item_params_from_master(series: pd.DataFrame, master: pd.DataFrame, key: str, freq: str | None = None) -> pd.DataFrame:
    """Join an item master (lead_time_weeks|_days|lead_time, lead_time_std_*, unit_cost, moq, pack_size ...) onto
    series ids. Lead times are converted to periods of the dataset frequency."""
    m = master.copy()
    days_per_period = 365.25 / periods_per_year(freq)
    for unit, factor in (("weeks", 7.0), ("days", 1.0)):
        for src, dst in ((f"lead_time_{unit}", "lead_time"), (f"lead_time_std_{unit}", "lead_time_std")):
            if src in m.columns and dst not in m.columns:
                m[dst] = m[src].astype(float) * factor / days_per_period
    m = m.rename(columns={"cost": "unit_cost", "min_order_qty": "moq", "case_pack": "pack_size"}).drop_duplicates(key)
    keep = [c for c in ("lead_time", "lead_time_std", "unit_cost", "moq", "pack_size", "service_level", "order_cost") if c in m.columns]
    out = series[["unique_id", key]].drop_duplicates("unique_id").merge(m[[key, *keep]], on=key, how="left")
    return out.drop(columns=[key])


def summarize_policy(pol: pd.DataFrame) -> dict[str, Any]:
    return {
        "series": int(len(pol)),
        "status_counts": {k: int(v) for k, v in pol["status"].value_counts().items()},
        "total_safety_stock_units": round(float(pol["safety_stock"].sum()), 1),
        "total_recommended_order_units": round(float(pol["recommended_order"].sum()), 1),
        "total_order_value": round(float(pol["order_value"].sum()), 2),
        "ss_holding_cost_per_year": round(float(pol["ss_holding_cost_per_year"].sum()), 2),
        "stockout_risk_series": pol.loc[pol["status"] == "stockout_risk", "unique_id"].head(15).tolist(),
    }
