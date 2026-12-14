"""Hierarchical forecast reconciliation: Forecast_parent = Σ Forecast_children.

Independent base forecasts at different levels are usually *incoherent* (e.g. Total 11,000 vs North 6,500 +
South 4,000 = 10,500). Reconciliation maps base forecasts ŷ (all nodes) to coherent forecasts ỹ = S·P·ŷ where S is
the summing matrix (nodes × bottom series) and P maps to the bottom level.

Methods
-------
bottom_up        P = [0 | I]: use bottom forecasts only, aggregate up. Coherent by construction; weak when the
                 bottom level is sparse/intermittent.
top_down_ahp     forecast the top, split by Average of Historical Proportions  p_j = mean_t(y_jt / y_t)
top_down_pha     split by Proportions of Historical Averages               p_j = mean(y_j) / mean(y)
top_down_fp      split by Forecast Proportions (ratios of base forecasts down each path) — adapts to changing mix
middle_out       forecast at a chosen level (e.g. region/warehouse): aggregate upward, disaggregate downward by
                 forecast proportions
ols              MinT with W = I
wls_struct       MinT with W = diag(S·1) (number of bottom series under each node)
wls_var          MinT with W = diag(residual variances)
mint_cov         MinT with W = full sample covariance of base-forecast errors
mint_shrink      MinT with W = Schäfer–Strimmer shrinkage of the covariance towards its diagonal (production default:
                 the full covariance is unstable when data is limited)

MinT (Wickramasuriya, Athanasopoulos & Hyndman 2019):  ỹ = S (Sᵀ W⁻¹ S)⁻¹ Sᵀ W⁻¹ ŷ
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

import numpy as np
import pandas as pd

METHODS = ("bottom_up", "top_down_ahp", "top_down_pha", "top_down_fp", "middle_out", "ols", "wls_struct", "wls_var",
           "mint_cov", "mint_shrink")
METHOD_DESCRIPTIONS = {
    "bottom_up": "Forecast the lowest level (SKU/store) and add up. Simple and coherent; suffers when SKUs are sparse.",
    "top_down_ahp": "Forecast the total and split it by the average of historical proportions.",
    "top_down_pha": "Forecast the total and split it by proportions of historical averages.",
    "top_down_fp": "Forecast the total and split it by the ratios of the base forecasts down the tree (adapts to mix changes).",
    "middle_out": "Forecast a middle level (e.g. region), add up above it and split down below it.",
    "ols": "Minimum Trace with identity weights (least-squares adjustment of all levels).",
    "wls_struct": "Minimum Trace weighting each node by how many SKUs it contains.",
    "wls_var": "Minimum Trace weighting each node by its forecast-error variance.",
    "mint_cov": "Minimum Trace with the full forecast-error covariance across levels.",
    "mint_shrink": "Minimum Trace with a shrunk covariance (stable with limited data) — the production default.",
}


@dataclass
class Hierarchy:
    nodes: list[str]  # all nodes, top-down: "Total", "North", "North/N1", ..., bottom ids
    levels: list[str]  # level name per node ("Total", "region", "store", "sku")
    bottom: list[str]  # bottom series (unique_id)
    S: np.ndarray  # n_nodes × n_bottom
    parent: dict[str, str | None] = field(default_factory=dict)
    level_names: list[str] = field(default_factory=list)

    @property
    def n(self) -> int:
        return len(self.nodes)

    def children(self, node: str) -> list[str]:
        return [c for c, p in self.parent.items() if p == node]

    def level_nodes(self, level: str) -> list[str]:
        return [n for n, lv in zip(self.nodes, self.levels) if lv == level]

    def index(self) -> dict[str, int]:
        return {n: i for i, n in enumerate(self.nodes)}


def build_hierarchy(keys: pd.DataFrame, levels: list[str], sep: str = "/") -> Hierarchy:
    """``keys``: one row per bottom series with ``unique_id`` and the level columns (top -> bottom)."""
    keys = keys.drop_duplicates("unique_id").sort_values(levels + ["unique_id"]).reset_index(drop=True)
    bottom = keys["unique_id"].astype(str).tolist()
    nodes: list[str] = ["Total"]
    node_levels: list[str] = ["Total"]
    parent: dict[str, str | None] = {"Total": None}
    members: dict[str, list[int]] = {"Total": list(range(len(bottom)))}
    for k, lv in enumerate(levels):
        path = keys[levels[: k + 1]].astype(str).agg(sep.join, axis=1)
        is_bottom_level = k == len(levels) - 1 and (path == keys["unique_id"].astype(str)).all()
        if is_bottom_level:
            break
        for name, idx in path.groupby(path).groups.items():
            nodes.append(str(name))
            node_levels.append(lv)
            parent[str(name)] = "Total" if k == 0 else sep.join(str(name).split(sep)[:k])
            members[str(name)] = list(idx)
    last_upper_level = None
    for k in range(len(levels) - 1, -1, -1):
        if levels[k] in node_levels:
            last_upper_level = k
            break
    bottom_level = levels[-1] if levels else "bottom"
    for i, uid in enumerate(bottom):
        nodes.append(uid)
        node_levels.append(bottom_level)
        if last_upper_level is None:
            parent[uid] = "Total"
        else:
            parent[uid] = sep.join(str(keys.loc[i, c]) for c in levels[: last_upper_level + 1])
        members[uid] = [i]
    S = np.zeros((len(nodes), len(bottom)))
    for r, n in enumerate(nodes):
        S[r, members[n]] = 1.0
    lv_names = ["Total"] + [lv for lv in levels if lv in node_levels]
    if bottom_level not in lv_names:
        lv_names.append(bottom_level)
    return Hierarchy(nodes=nodes, levels=node_levels, bottom=bottom, S=S, parent=parent, level_names=lv_names)


def aggregate(df: pd.DataFrame, H: Hierarchy, value: str = "y") -> pd.DataFrame:
    """Bottom long frame (unique_id, ds, value) -> wide frame (ds × nodes) for every node of the hierarchy."""
    wide = df.pivot_table(index="ds", columns="unique_id", values=value, aggfunc="sum").reindex(columns=H.bottom).fillna(0.0)
    allv = wide.to_numpy() @ H.S.T
    return pd.DataFrame(allv, index=wide.index, columns=H.nodes)


# --- coherence ----------------------------------------------------------------------------------------
def coherence_report(base: pd.DataFrame, H: Hierarchy, top: int = 10) -> dict[str, Any]:
    """``base``: wide frame (ds × nodes). For every parent: gap = forecast(parent) − Σ forecast(children)."""
    rows = []
    for p in H.nodes:
        kids = H.children(p)
        if not kids or p not in base.columns:
            continue
        ks = [k for k in kids if k in base.columns]
        s = base[ks].sum(axis=1)
        gap = base[p] - s
        rows.append({
            "parent": p, "level": H.levels[H.nodes.index(p)], "children": len(ks),
            "parent_total": float(base[p].sum()), "children_total": float(s.sum()), "gap": float(gap.sum()),
            "max_abs_gap": float(gap.abs().max()), "rel_gap": float(gap.sum() / base[p].sum()) if base[p].sum() else 0.0,
        })
    rep = pd.DataFrame(rows)
    if rep.empty:
        return {"coherent": True, "max_abs_gap": 0.0, "parents": []}
    worst = rep.reindex(rep["gap"].abs().sort_values(ascending=False).index).head(top)
    return {
        "coherent": bool(rep["max_abs_gap"].max() < 1e-6),
        "max_abs_gap": float(rep["max_abs_gap"].max()),
        "total_abs_gap": float(rep["gap"].abs().sum()),
        "parents": worst.round(4).to_dict("records"),
    }


# --- covariance estimators ------------------------------------------------------------------------------
def shrink_covariance(res: np.ndarray) -> tuple[np.ndarray, float]:
    """Schäfer–Strimmer shrinkage towards the diagonal (as used by MinT-shrink). Returns (W, lambda)."""
    res = res[~np.isnan(res).any(axis=1)]
    T, n = res.shape
    X = res - res.mean(axis=0)
    cov = X.T @ X / max(T - 1, 1)
    sd = np.sqrt(np.clip(np.diag(cov), 1e-12, None))
    xs = X / sd
    corm = xs.T @ xs / max(T - 1, 1)
    v = (1.0 / (T * (T - 1))) * ((xs**2).T @ (xs**2) - (1.0 / T) * (xs.T @ xs) ** 2)
    np.fill_diagonal(v, 0.0)
    d = (corm - np.eye(n)) ** 2
    np.fill_diagonal(d, 0.0)
    lam = float(np.clip(v.sum() / max(d.sum(), 1e-12), 0.0, 1.0))
    W = lam * np.diag(np.diag(cov)) + (1 - lam) * cov
    return W, lam


def mint_matrix(S: np.ndarray, W: np.ndarray) -> np.ndarray:
    """P = (Sᵀ W⁻¹ S)⁻¹ Sᵀ W⁻¹ (bottom × nodes)."""
    try:
        Winv = np.linalg.inv(W)
    except np.linalg.LinAlgError:
        Winv = np.linalg.pinv(W)
    A = S.T @ Winv @ S
    try:
        return np.linalg.solve(A, S.T @ Winv)
    except np.linalg.LinAlgError:
        return np.linalg.pinv(A) @ S.T @ Winv


# --- reconciliation ---------------------------------------------------------------------------------------
def _proportions_hist(hist_bottom: np.ndarray, kind: str) -> np.ndarray:
    tot = hist_bottom.sum(axis=1)
    if kind == "ahp":
        with np.errstate(divide="ignore", invalid="ignore"):
            share = np.where(tot[:, None] > 0, hist_bottom / tot[:, None], np.nan)
        p = np.nanmean(share, axis=0)
    else:
        p = hist_bottom.mean(axis=0) / max(tot.mean(), 1e-12)
    p = np.nan_to_num(p, nan=0.0)
    return p / p.sum() if p.sum() > 0 else np.full(len(p), 1.0 / len(p))


def _forecast_proportions(base: np.ndarray, H: Hierarchy, start: str) -> np.ndarray:
    """For every bottom series under ``start``: product of child/Σsiblings base-forecast ratios along the path.
    ``base``: nodes × h. Returns bottom × h proportions (zeros outside the subtree)."""
    idx = H.index()
    h = base.shape[1]
    props = np.zeros((len(H.bottom), h))

    def walk(node: str, share: np.ndarray) -> None:
        kids = H.children(node)
        if not kids:
            props[H.bottom.index(node)] = share
            return
        kb = np.array([np.clip(base[idx[k]], 0, None) for k in kids])  # kids × h
        tot = kb.sum(axis=0)
        for j, k in enumerate(kids):
            with np.errstate(divide="ignore", invalid="ignore"):
                r = np.where(tot > 0, kb[j] / tot, 1.0 / len(kids))
            walk(k, share * r)

    walk(start, np.ones(h))
    return props


def reconcile(base: np.ndarray, H: Hierarchy, method: str = "mint_shrink", *, residuals: np.ndarray | None = None,
              history_bottom: np.ndarray | None = None, middle_level: str | None = None, nonnegative: bool = True) -> tuple[np.ndarray, dict[str, Any]]:
    """``base``: nodes × h base forecasts. Returns (nodes × h reconciled, info)."""
    if method not in METHODS:
        raise ValueError(f"unknown method '{method}' (choose from {METHODS})")
    S = H.S
    nb = len(H.bottom)
    idx = H.index()
    info: dict[str, Any] = {"method": method, "description": METHOD_DESCRIPTIONS[method]}
    if method == "bottom_up":
        bottom = base[-nb:]
    elif method.startswith("top_down"):
        top = base[idx["Total"]]
        if method == "top_down_fp":
            bottom = _forecast_proportions(base, H, "Total") * top
        else:
            if history_bottom is None:
                raise ValueError("top-down with historical proportions needs history_bottom")
            p = _proportions_hist(history_bottom, method[-3:])
            bottom = np.outer(p, top)
            info["proportions_top5"] = sorted(zip(H.bottom, p.round(4).tolist()), key=lambda t: -t[1])[:5]
    elif method == "middle_out":
        level = middle_level or (H.level_names[1] if len(H.level_names) > 2 else H.level_names[-1])
        mids = H.level_nodes(level)
        if not mids:
            raise ValueError(f"level '{middle_level}' not in hierarchy {H.level_names}")
        bottom = np.zeros((nb, base.shape[1]))
        for m in mids:
            bottom += _forecast_proportions(base, H, m) * base[idx[m]]
        info["middle_level"] = level
    else:
        if method == "ols":
            W = np.eye(H.n)
        elif method == "wls_struct":
            W = np.diag(S.sum(axis=1))
        else:
            if residuals is None:
                raise ValueError(f"{method} needs residuals (T × nodes)")
            r = residuals[~np.isnan(residuals).any(axis=1)]
            if method == "wls_var":
                W = np.diag(np.clip(r.var(axis=0, ddof=1), 1e-9, None))
            elif method == "mint_cov":
                W = np.cov(r, rowvar=False) + 1e-9 * np.eye(H.n)
            else:
                W, lam = shrink_covariance(r)
                W = W + 1e-9 * np.eye(H.n)
                info["shrinkage_lambda"] = round(lam, 4)
        P = mint_matrix(S, W)
        bottom = P @ base
    if nonnegative:
        bottom = np.clip(bottom, 0, None)  # set-negative-to-zero on the bottom, then re-aggregate (stays coherent)
    out = S @ bottom
    return out, info


def ses_residuals(hist: pd.DataFrame, season: int = 1, alphas: np.ndarray | None = None) -> np.ndarray:
    """One-step in-sample errors of simple exponential smoothing fitted *independently per node* (α tuned per node on
    the seasonally-differenced series when there is enough history). Because every node gets its own model, the errors
    are not coherent — exactly the property MinT's covariance needs (naive residuals are linear in the data, so their
    covariance is degenerate and MinT collapses to WLS)."""
    v = hist.to_numpy(dtype=float)
    m = season if season > 1 and v.shape[0] > 3 * season else 0
    x = v[m:] - v[:-m] if m else v
    alphas = alphas if alphas is not None else np.linspace(0.05, 0.95, 19)
    T, n = x.shape
    best_sse = np.full(n, np.inf)
    best = np.zeros((T - 1, n))
    for a in alphas:
        lvl = x[0].copy()
        err = np.empty((T - 1, n))
        for t in range(1, T):
            err[t - 1] = x[t] - lvl
            lvl = lvl + a * err[t - 1]
        sse = np.nansum(err[5:] ** 2, axis=0)
        better = sse < best_sse
        best_sse[better] = sse[better]
        best[:, better] = err[:, better]
    return best[5:]


def naive_residuals(hist: pd.DataFrame, season: int = 1) -> np.ndarray:
    """One-step naive (or seasonal-naive) in-sample errors per node — a proxy for base-forecast error covariance."""
    v = hist.to_numpy(dtype=float)
    m = season if season > 1 and v.shape[0] > 2 * season else 1
    return v[m:] - v[:-m]
