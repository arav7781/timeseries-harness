"""Monte Carlo validation of a periodic-review order-up-to (R=1, S) policy with backorders.

Checks that the computed order-up-to level actually delivers the target service level under the forecast's
demand uncertainty (and lead-time variability), before anyone trusts it with real money.
"""

from __future__ import annotations

import numpy as np
import pandas as pd


def sample_lead_times(rng: np.random.Generator, mean: float, std: float, size: tuple[int, int]) -> np.ndarray:
    """Integer lead times with the assumed mean and variance: a 3-point distribution {m-1, m, m+1} (plus a two-point
    mix for a fractional mean) when std ≤ ~1, otherwise a rounded normal with the rounding variance removed."""
    lo = int(np.floor(mean))
    frac = mean - lo
    if std <= 0:
        base = np.where(rng.random(size) < frac, lo + 1, lo)
        return np.clip(base, 0, None).astype(int)
    var_mix = frac * (1 - frac)
    extra = std**2 - var_mix
    if 0 <= extra <= 1.0:
        p = extra / 2                                   # P(-1) = P(+1) = p → variance 2p
        u = rng.random(size)
        step = np.where(u < p, -1, np.where(u > 1 - p, 1, 0))
        base = np.where(rng.random(size) < frac, lo + 1, lo)
        return np.clip(base + step, 0, None).astype(int)
    sd = np.sqrt(max(std**2 - 1 / 12, 1e-9))
    return np.clip(np.rint(rng.normal(mean, sd, size)), 0, 104).astype(int)


def simulate_series(mu: float, sigma: float, S: float, lead_time: float, lead_time_std: float = 0.0,
                    periods: int = 400, reps: int = 200, seed: int = 0) -> dict[str, float]:
    rng = np.random.default_rng(seed)
    warm = 20
    T = periods + warm
    demand = np.clip(rng.normal(mu, max(sigma, 1e-9), size=(reps, T)), 0, None)
    L = sample_lead_times(rng, lead_time, lead_time_std, (reps, T))
    arrivals = np.zeros((reps, T + 60))
    net = np.full(reps, S)
    pipeline = np.zeros(reps)
    stockout_periods = np.zeros(reps)
    short = np.zeros(reps)
    total = np.zeros(reps)
    rows = np.arange(reps)
    for t in range(T):
        net = net + arrivals[:, t]
        pipeline = pipeline - arrivals[:, t]
        order = np.clip(S - (net + pipeline), 0, None)
        imm = L[:, t] == 0                      # zero lead time: arrives before demand this period
        net = net + np.where(imm, order, 0.0)
        later = ~imm
        arrivals[rows[later], t + L[later, t]] += order[later]
        pipeline = pipeline + np.where(later, order, 0.0)
        before = net.copy()
        d = demand[:, t]
        net = net - d
        if t >= warm:
            stockout_periods += (net < 0)
            short += np.clip(d - np.clip(before, 0, None), 0, None)
            total += d
    csl = 1 - stockout_periods / periods
    fill = 1 - short / np.maximum(total, 1e-9)
    return {"achieved_cycle_service_level": float(np.mean(csl)), "achieved_fill_rate": float(np.mean(fill)),
            "csl_p05": float(np.quantile(csl, 0.05)), "csl_p95": float(np.quantile(csl, 0.95))}


def simulate_policy(pol: pd.DataFrame, periods: int = 300, reps: int = 150, max_series: int = 200) -> pd.DataFrame:
    rows = []
    for r in pol.head(max_series).itertuples():
        if r.mu_d <= 0:
            continue
        res = simulate_series(r.mu_d, r.sigma_d, r.order_up_to, r.lead_time, r.lead_time_std, periods, reps,
                              seed=abs(hash(r.unique_id)) % (2**32))
        rows.append({"unique_id": r.unique_id, "target": r.service_level, "service_type": r.service_type, **res,
                     "gap_pp": round((res["achieved_cycle_service_level"] if r.service_type == "cycle" else res["achieved_fill_rate"]) * 100 - r.service_level * 100, 2)})
    return pd.DataFrame(rows)
