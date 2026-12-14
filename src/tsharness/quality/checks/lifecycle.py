"""Product lifecycle, master data, freshness/restatement and drift checks."""

from __future__ import annotations

import numpy as np
import pandas as pd

from tsharness.quality.base import CheckContext, Issue, check, series_list


def _periods(a: pd.Timestamp, b: pd.Timestamp, freq: str | None) -> float:
    days = (b - a) / pd.Timedelta(days=1)
    step = {"W": 7.0, "D": 1.0, "M": 30.44, "Q": 91.3, "B": 1.4}.get((freq or "W")[0].upper(), 7.0)
    return days / step


def master_key(c: CheckContext) -> str | None:
    if c.master is None:
        return None
    for col in reversed(c.spec.id_cols):
        if col in c.master.columns:
            return col
    return None


def supersession_pairs(df: pd.DataFrame, c: CheckContext) -> tuple[dict[str, str], str]:
    """Return ({old_unique_id: new_unique_id}, source) from master data, else from the heuristic."""
    ids = c.spec.id_cols
    key = master_key(c)
    pairs: dict[str, str] = {}
    present = set(df["unique_id"].unique())
    if key and "successor" in c.master.columns and key in df.columns:
        succ = c.master.dropna(subset=["successor"])
        succ = succ[succ["successor"].astype(str).str.len() > 0]
        mapping = dict(zip(succ[key].astype(str), succ["successor"].astype(str)))
        if mapping:
            pos = ids.index(key)
            for uid in present:
                parts = uid.split(c.spec.id_sep)
                if len(parts) == len(ids) and parts[pos] in mapping:
                    new_parts = list(parts)
                    new_parts[pos] = mapping[parts[pos]]
                    nu = c.spec.id_sep.join(new_parts)
                    if nu in present:
                        pairs[uid] = nu
            if pairs:
                return pairs, "master"
    if len(ids) < 2:
        return {}, "none"
    rng = df.groupby("unique_id").agg(start=("ds", "min"), end=("ds", "max"), level=("y", "mean"))
    gmin, gmax = df["ds"].min(), df["ds"].max()
    key = key or ids[-1]
    pos = ids.index(key) if key in ids else len(ids) - 1
    rng["group"] = [c.spec.id_sep.join(p for i, p in enumerate(u.split(c.spec.id_sep)) if i != pos) for u in rng.index]
    for _, g in rng.groupby("group"):
        enders = g[_periods(g["end"], pd.Series(gmax, index=g.index), c.freq) > 2]
        starters = g[_periods(pd.Series(gmin, index=g.index), g["start"], c.freq) > 2]
        for o, orow in enders.iterrows():
            for n, nrow in starters.iterrows():
                if o == n:
                    continue
                gap = _periods(orow["end"], nrow["start"], c.freq)
                ratio = (nrow["level"] + 1e-9) / (orow["level"] + 1e-9)
                if 0 < gap <= 2.5 and 1 / 3 <= ratio <= 3:
                    pairs[o] = n
    return pairs, "heuristic" if pairs else "none"


@check("lifecycle.supersession", "lifecycle", "Old SKU replaced by a new SKU (history must be stitched)")
def supersession(df: pd.DataFrame, c: CheckContext) -> list[Issue]:
    pairs, source = supersession_pairs(df, c)
    if not pairs:
        return []
    ids, n = series_list(list(pairs))
    auto = source == "master"
    return [Issue(code="lifecycle.supersession", family="lifecycle", severity="warning", n_series=n, affected_series=ids,
                  message=f"{n} series were superseded by a successor (source: {source}); without stitching the new "
                          "item looks like a cold start and the old one like a discontinuation",
                  evidence={"pairs": dict(list(pairs.items())[:30]), "source": source},
                  fix={"action": "stitch_supersession", "params": {"mapping": pairs}, "auto": auto})]


@check("lifecycle.short_history", "lifecycle", "Series too short for reliable statistical models")
def short_history(df: pd.DataFrame, c: CheckContext) -> list[Issue]:
    n_obs = df.groupby("unique_id")["y"].count()
    short = n_obs[n_obs < c.thresholds.min_history]
    out = []
    if not short.empty:
        ids, n = series_list(short.index)
        out.append(Issue(code="lifecycle.short_history", family="lifecycle", severity="info", n_series=n, affected_series=ids,
                         message=f"{n} series have < {c.thresholds.min_history} observations: route to cold-start/analog forecasting"))
    if c.season > 1:
        no_season = n_obs[(n_obs >= c.thresholds.min_history) & (n_obs < 2 * c.season)]
        if not no_season.empty:
            ids, n = series_list(no_season.index)
            out.append(Issue(code="lifecycle.short_for_seasonality", family="lifecycle", severity="info", n_series=n,
                             affected_series=ids,
                             message=f"{n} series have < 2 seasonal cycles ({2 * c.season} periods); seasonal models fall back"))
    return out


@check("lifecycle.discontinued", "lifecycle", "Series that stopped reporting (discontinued items/locations)")
def discontinued(df: pd.DataFrame, c: CheckContext) -> list[Issue]:
    gmax = df["ds"].max()
    last = df.groupby("unique_id")["ds"].max()
    lag = last.map(lambda d: _periods(d, gmax, c.freq))
    disc = lag[lag > c.thresholds.discontinued_after_periods]
    if disc.empty:
        return []
    ids, n = series_list(disc.index)
    return [Issue(code="lifecycle.discontinued", family="lifecycle", severity="info", n_series=n, affected_series=ids,
                  message=f"{n} series stopped reporting > {c.thresholds.discontinued_after_periods} periods ago; "
                          "exclude from forecasting unless superseded",
                  fix={"action": "drop_series", "params": {"ids": list(disc.index)}, "auto": False})]


@check("lifecycle.new_items", "lifecycle", "Recently launched series")
def new_items(df: pd.DataFrame, c: CheckContext) -> list[Issue]:
    gmin, gmax = df["ds"].min(), df["ds"].max()
    first = df.groupby("unique_id")["ds"].min()
    new = first[(first > gmin) & (first.map(lambda d: _periods(d, gmax, c.freq)) <= 13)]
    if new.empty:
        return []
    ids, n = series_list(new.index)
    return [Issue(code="lifecycle.new_items", family="lifecycle", severity="info", n_series=n, affected_series=ids,
                  message=f"{n} series launched within the last 13 periods (consider analog/cold-start forecasts)")]


@check("lifecycle.intermittent", "lifecycle", "Intermittent/lumpy demand share (ADI >= 1.32)")
def intermittent(df: pd.DataFrame, c: CheckContext) -> list[Issue]:
    g = df.groupby("unique_id")["y"]
    adi = g.size() / g.apply(lambda s: max(int((s > 0).sum()), 1))
    inter = adi[adi >= 1.32]
    if inter.empty:
        return []
    ids, n = series_list(inter.index)
    return [Issue(code="lifecycle.intermittent", family="lifecycle", severity="info", n_series=n, affected_series=ids,
                  message=f"{n} series have intermittent demand (ADI >= 1.32): use Croston/TSB/ADIDA-type models")]


@check("master.orphans", "master", "Series ids missing from the item/location master")
def orphans(df: pd.DataFrame, c: CheckContext) -> list[Issue]:
    key = master_key(c)
    if not key or key not in df.columns:
        return []
    known = set(c.master[key].astype(str))
    vals = df[key].astype(str)
    bad = ~vals.isin(known)
    out = []
    if bad.any():
        ids, n = series_list(df.loc[bad, "unique_id"])
        out.append(Issue(code="master.orphans", family="master", severity="error", n_rows=int(bad.sum()), n_series=n,
                         affected_series=ids,
                         message=f"{vals[bad].nunique()} {key} values are not in the master data "
                                 f"(e.g. {sorted(vals[bad].unique())[:5]}): lead times/costs unknown"))
    unused = known - set(vals)
    if unused:
        out.append(Issue(code="master.unused_records", family="master", severity="info",
                         message=f"{len(unused)} master {key} records have no sales history (e.g. {sorted(unused)[:5]})"))
    return out


@check("master.duplicate_records", "master", "Duplicate keys in master data")
def master_duplicates(df: pd.DataFrame, c: CheckContext) -> list[Issue]:
    key = master_key(c)
    if not key:
        return []
    d = int(c.master.duplicated(key).sum())
    if not d:
        return []
    return [Issue(code="master.duplicate_records", family="master", severity="warning", n_rows=d,
                  message=f"{d} duplicate '{key}' records in master data (conflicting attributes)")]


@check("master.conflicting_hierarchy", "master", "A child mapped to more than one parent in the hierarchy")
def conflicting_hierarchy(df: pd.DataFrame, c: CheckContext) -> list[Issue]:
    levels = [lv for lv in c.spec.hierarchy if lv in df.columns]
    out = []
    for parent, child in zip(levels, levels[1:]):
        # a child code is only expected to be unique within its parent at the bottom (e.g. SKU in many stores)
        if child == levels[-1]:
            continue
        nparents = df.groupby(child)[parent].nunique()
        bad = nparents[nparents > 1]
        if not bad.empty:
            out.append(Issue(code="master.conflicting_hierarchy", family="master", severity="error", n_series=len(bad),
                             message=f"{len(bad)} '{child}' values map to more than one '{parent}' "
                                     f"(e.g. {list(bad.index[:5])}); aggregation would double count"))
    return out


@check("freshness.lag", "freshness", "Latest data is older than the freshness SLA")
def freshness_lag(df: pd.DataFrame, c: CheckContext) -> list[Issue]:
    if c.as_of is None:
        return []
    lag = _periods(df["ds"].max(), c.as_of, c.freq)
    if lag <= c.thresholds.freshness_sla_periods:
        return []
    sev = "error" if lag > 3 * c.thresholds.freshness_sla_periods else "warning"
    return [Issue(code="freshness.lag", family="freshness", severity=sev,
                  message=f"latest data is {lag:.1f} periods old (SLA {c.thresholds.freshness_sla_periods}); "
                          "the feed may be stale",
                  evidence={"latest": str(df["ds"].max().date()), "as_of": str(c.as_of.date())})]


@check("freshness.late_series", "freshness", "Series whose latest periods have not arrived yet (late-arriving data)")
def late_series(df: pd.DataFrame, c: CheckContext) -> list[Issue]:
    gmax = df["ds"].max()
    last = df.groupby("unique_id")["ds"].max()
    lag = last.map(lambda d: _periods(d, gmax, c.freq))
    late = lag[(lag >= 0.9) & (lag <= c.thresholds.late_series_periods)]
    if late.empty:
        return []
    ids, n = series_list(late.index)
    return [Issue(code="freshness.late_series", family="freshness", severity="warning", n_series=n, affected_series=ids,
                  message=f"{n} series are missing their most recent 1-{c.thresholds.late_series_periods} periods "
                          "(late-arriving data; do not treat as zero demand)")]


@check("freshness.restatement", "freshness", "Historical values changed versus the previous snapshot")
def restatement(df: pd.DataFrame, c: CheckContext) -> list[Issue]:
    if c.previous is None:
        return []
    m = df[["unique_id", "ds", "y"]].merge(c.previous[["unique_id", "ds", "y"]], on=["unique_id", "ds"], suffixes=("", "_prev"))
    if m.empty:
        return []
    diff = (m["y"] - m["y_prev"]).abs()
    bad = diff > np.maximum(1.0, c.thresholds.restatement_rel_tol * m["y_prev"].abs())
    if not bad.any():
        return []
    ids, n = series_list(m.loc[bad, "unique_id"])
    return [Issue(code="freshness.restatement", family="freshness", severity="warning", n_rows=int(bad.sum()), n_series=n,
                  affected_series=ids,
                  message=f"{int(bad.sum())} historical values were restated since the previous snapshot "
                          f"(net change {float((m.loc[bad, 'y'] - m.loc[bad, 'y_prev']).sum()):+.1f})")]


def psi(expected: np.ndarray, actual: np.ndarray, bins: int = 10) -> float:
    expected, actual = expected[np.isfinite(expected)], actual[np.isfinite(actual)]
    if len(expected) < 20 or len(actual) < 20:
        return 0.0
    edges = np.unique(np.quantile(expected, np.linspace(0, 1, bins + 1)))
    if len(edges) < 3:
        return 0.0
    e = np.histogram(np.clip(expected, edges[0], edges[-1]), edges)[0] / len(expected)
    a = np.histogram(np.clip(actual, edges[0], edges[-1]), edges)[0] / len(actual)
    e, a = np.clip(e, 1e-4, None), np.clip(a, 1e-4, None)
    return float(np.sum((a - e) * np.log(a / e)))


@check("drift.distribution", "drift", "Recent demand distribution shifted vs the baseline window (PSI/KS)")
def distribution_drift(df: pd.DataFrame, c: CheckContext) -> list[Issue]:
    w = c.thresholds.drift_window
    periods = np.sort(df["ds"].dropna().unique())
    if len(periods) < 3 * w:
        return []
    d = df.dropna(subset=["y"]).copy()
    d["yn"] = d["y"] / d.groupby("unique_id")["y"].transform(lambda s: max(float(s.abs().mean()), 1e-9))
    recent = d[d["ds"] >= periods[-w]]["yn"].to_numpy()
    base = d[(d["ds"] < periods[-w]) & (d["ds"] >= periods[-3 * w])]["yn"].to_numpy()
    value = psi(base, recent)
    from scipy import stats

    ks = stats.ks_2samp(base, recent) if len(base) > 20 and len(recent) > 20 else None
    if value < 0.1:
        return []
    sev = "warning" if value >= c.thresholds.psi_warn else "info"
    return [Issue(code="drift.distribution", family="drift", severity=sev,
                  message=f"demand distribution shifted in the last {w} periods (PSI {value:.3f}); re-validate models",
                  evidence={"psi": round(value, 4), "ks_pvalue": float(ks.pvalue) if ks else None})]


@check("drift.unflagged_promotions", "drift", "Spikes in non-promo periods (promo calendar may be incomplete)")
def unflagged_promotions(df: pd.DataFrame, c: CheckContext) -> list[Issue]:
    promo = c.col("promo", df)
    if not promo:
        return []
    from tsharness.quality.checks.values import robust_resid_z

    d = df.dropna(subset=["y"]).sort_values(["unique_id", "ds"])
    z = robust_resid_z(d)
    spikes = (z > 3.5) & (z <= c.thresholds.outlier_z) & (d[promo].fillna(0) <= 0)
    rate = float(spikes.mean())
    if rate < 0.01:
        return []
    ids, n = series_list(d.loc[spikes, "unique_id"])
    return [Issue(code="drift.unflagged_promotions", family="drift", severity="info", n_rows=int(spikes.sum()), n_series=n,
                  affected_series=ids,
                  message=f"{int(spikes.sum())} uplift-like spikes ({rate:.1%} of rows) occur in weeks not flagged as promo")]
