"""Value, demand-censoring and unit/currency checks."""

from __future__ import annotations

import numpy as np
import pandas as pd

from tsharness.quality.base import CheckContext, Issue, check, series_list

PACK_FACTORS = (6, 10, 12, 20, 24, 48, 100, 1000)


def robust_resid_z(df: pd.DataFrame, window: int = 9, col: str = "y") -> pd.Series:
    """Robust z-score of each value against a centred rolling median (handles trend & seasonality)."""
    g = df.groupby("unique_id")[col]
    med = g.transform(lambda s: s.rolling(window, center=True, min_periods=3).median())
    resid = df[col] - med
    mad = resid.groupby(df["unique_id"]).transform(lambda r: (r - r.median()).abs().median())
    scale = 1.4826 * mad
    floor = g.transform(lambda s: max(1.0, 0.05 * float(np.nanmedian(np.abs(s))) if len(s) else 1.0))
    return resid / np.maximum(scale, floor)


@check("values.missing", "values", "Null target values")
def missing(df: pd.DataFrame, c: CheckContext) -> list[Issue]:
    bad = df["y"].isna()
    if not bad.any():
        return []
    ids, n = series_list(df.loc[bad, "unique_id"])
    both = df.loc[bad, "unique_id"].isin(df.loc[df["y"] == 0, "unique_id"])
    return [Issue(code="values.missing", family="values", severity="warning", n_rows=int(bad.sum()), n_series=n,
                  affected_series=ids,
                  message=f"{int(bad.sum())} null target values ({int(both.sum())} in series that also report "
                          "explicit zeros — zero vs missing is ambiguous)",
                  fix={"action": "fill_missing", "params": {"method": "interpolate"}, "auto": True})]


@check("values.negative", "values", "Negative demand (returns/corrections)")
def negative(df: pd.DataFrame, c: CheckContext) -> list[Issue]:
    bad = df["y"] < 0
    if not bad.any():
        return []
    ids, n = series_list(df.loc[bad, "unique_id"])
    return [Issue(code="values.negative", family="values", severity="warning", n_rows=int(bad.sum()), n_series=n,
                  affected_series=ids,
                  message=f"{int(bad.sum())} negative values (returns netted into sales); demand should be >= 0",
                  evidence={"min": float(df.loc[bad, "y"].min())},
                  fix={"action": "clip_negatives", "params": {"mode": "returns_column"}, "auto": True})]


@check("values.outliers", "values", "Extreme values vs a robust rolling baseline (data-entry errors)")
def outliers(df: pd.DataFrame, c: CheckContext) -> list[Issue]:
    d = df.dropna(subset=["y"]).sort_values(["unique_id", "ds"])
    if d.empty:
        return []
    z = robust_resid_z(d, c.thresholds.outlier_window)
    bad = (z.abs() > c.thresholds.outlier_z) & (d["y"] != 0)   # zeros are handled by the stockout/censoring checks
    for role in ("promo", "event"):
        col = c.col(role, d)
        if col:
            bad &= ~((d[col].fillna(0) > 0) & (z > 0) & (z < 2 * c.thresholds.outlier_z))
    if not bad.any():
        return []
    rows = d.loc[bad, ["unique_id", "ds", "y"]].head(20)
    ids, n = series_list(d.loc[bad, "unique_id"])
    return [Issue(code="values.outliers", family="values", severity="warning", n_rows=int(bad.sum()), n_series=n,
                  affected_series=ids,
                  message=f"{int(bad.sum())} extreme values (robust z > {c.thresholds.outlier_z}) not explained by promotions/events",
                  evidence={"examples": [{"unique_id": r.unique_id, "ds": str(r.ds.date()), "y": float(r.y)} for r in rows.itertuples()]},
                  fix={"action": "cap_outliers", "params": {"z": c.thresholds.outlier_z}, "auto": True})]


@check("values.flatline", "values", "Stuck feed: identical non-zero values for many periods")
def flatline(df: pd.DataFrame, c: CheckContext) -> list[Issue]:
    k = c.thresholds.flatline_periods
    bad = []
    for uid, g in df.sort_values("ds").groupby("unique_id"):
        tail = g["y"].tail(k)
        if len(tail) == k and tail.nunique() == 1 and float(tail.iloc[0] or 0) != 0:
            bad.append(uid)
    if not bad:
        return []
    ids, n = series_list(bad)
    return [Issue(code="values.flatline", family="values", severity="warning", n_series=n, affected_series=ids,
                  message=f"{n} series repeat the same non-zero value for the last {k} periods (stuck feed?)")]


@check("demand.stockout_censored", "censoring", "Zero sales caused by zero inventory (censored demand)")
def stockouts(df: pd.DataFrame, c: CheckContext) -> list[Issue]:
    oh = c.col("on_hand", df)
    if oh:
        bad = (df[oh].fillna(1) <= 0) & (df["y"].fillna(0) <= 0)
        if not bad.any():
            return []
        ids, n = series_list(df.loc[bad, "unique_id"])
        return [Issue(code="demand.stockout_censored", family="censoring", severity="warning", n_rows=int(bad.sum()),
                      n_series=n, affected_series=ids,
                      message=f"{int(bad.sum())} periods with zero sales and zero on-hand: lost sales, not zero demand. "
                              "Training on them biases the forecast (and safety stock) downward",
                      fix={"action": "impute_stockouts", "params": {}, "auto": True})]
    # heuristic without inventory: zero runs inside otherwise high-volume series
    flagged = []
    for uid, g in df.sort_values("ds").groupby("unique_id"):
        y = g["y"].fillna(0).to_numpy()
        if len(y) < 10 or np.mean(y) < 5 or (y == 0).mean() > 0.1:
            continue
        run, mx = 0, 0
        for v in y:
            run = run + 1 if v == 0 else 0
            mx = max(mx, run)
        if mx >= c.thresholds.stockout_zero_run:
            flagged.append(uid)
    if not flagged:
        return []
    ids, n = series_list(flagged)
    return [Issue(code="demand.possible_stockouts", family="censoring", severity="info", n_series=n, affected_series=ids,
                  message=f"{n} high-volume series have runs of zero sales (possible stockouts; no on-hand column to confirm)",
                  fix={"action": "impute_stockouts", "params": {"heuristic": True, "min_run": c.thresholds.stockout_zero_run}, "auto": False})]


@check("units.uom_mismatch", "units", "Mixed units of measure (eaches vs cases) within a series")
def uom_mismatch(df: pd.DataFrame, c: CheckContext) -> list[Issue]:
    uom = c.col("uom", df)
    if uom:
        n_uom = df.groupby("unique_id")[uom].nunique()
        bad = n_uom[n_uom > 1]
        if bad.empty and df[uom].nunique() <= 1:
            return []
        counts = df[uom].value_counts().to_dict()
        if bad.empty:
            return [Issue(code="units.uom_mixed_dataset", family="units", severity="warning",
                          message=f"dataset mixes units of measure across series: {counts}",
                          fix={"action": "convert_uom", "params": {"target": max(counts, key=counts.get)}, "auto": True})]
        ids, n = series_list(bad.index)
        rows = int(df[df["unique_id"].isin(bad.index)].groupby("unique_id")[uom].transform(lambda s: s != s.mode().iloc[0]).sum())
        return [Issue(code="units.uom_mismatch", family="units", severity="error", n_rows=rows, n_series=n,
                      affected_series=ids,
                      message=f"{n} series switch unit of measure ({counts}); quantities are not comparable",
                      evidence={"uom_counts": {str(k): int(v) for k, v in counts.items()}},
                      fix={"action": "convert_uom", "params": {"target": max(counts, key=counts.get)}, "auto": True})]
    # heuristic: level shift by a typical pack factor
    flagged = {}
    pc = c.col("price", df)
    for uid, g in df.sort_values("ds").groupby("unique_id"):
        y = g["y"].astype(float).to_numpy()
        if len(y) < 30 or np.nanmean(y) < 2:
            continue
        p = pd.to_numeric(g[pc], errors="coerce").to_numpy() if pc else None
        w = 13
        for t in range(w, len(y) - w + 1):
            a, b = np.nanmedian(y[t - w : t]), np.nanmedian(y[t : t + w])
            if min(a, b) < 3:          # shifts from/to near-zero are launches, stockouts or intermittency
                continue
            r = max(a, b) / min(a, b)
            f = min(PACK_FACTORS, key=lambda q: abs(q - r))
            if r >= 5.5 and abs(r - f) / f < 0.15:
                confirmed = None
                if p is not None:
                    pa, pb = np.nanmedian(p[t - w : t]), np.nanmedian(p[t : t + w])
                    pr = (pb / pa) if pa and pa > 0 else np.nan
                    expect = (a / b) if b else np.nan          # units ÷ f  ⇒  price × f
                    confirmed = bool(np.isfinite(pr) and abs(pr - expect) / expect < 0.25)
                    if not confirmed:
                        continue
                flagged[uid] = {"at": str(g["ds"].iloc[t].date()), "ratio": round(float(r), 2), "pack_factor": f,
                                "price_confirmed": confirmed}
                break
    if not flagged:
        return []
    ids, n = series_list(list(flagged))
    price_ok = any(v["price_confirmed"] for v in flagged.values())
    return [Issue(code="units.suspected_uom_switch", family="units", severity="warning" if price_ok else "info", n_series=n,
                  affected_series=ids,
                  message=f"{n} series show a sustained level shift matching a pack-size factor"
                          f"{' with the price moving inversely' if price_ok else ''} (possible each/case switch)",
                  evidence={"series": dict(list(flagged.items())[:20])})]


@check("units.mixed_currency", "units", "Mixed currencies in price/revenue columns")
def mixed_currency(df: pd.DataFrame, c: CheckContext) -> list[Issue]:
    cur = c.col("currency", df)
    if not cur or df[cur].nunique() <= 1:
        return []
    counts = {str(k): int(v) for k, v in df[cur].value_counts().items()}
    return [Issue(code="units.mixed_currency", family="units", severity="error", n_rows=int(len(df)),
                  message=f"prices are in multiple currencies {counts}; convert before using price as a driver",
                  evidence={"currencies": counts},
                  fix={"action": "convert_currency", "params": {"target": max(counts, key=counts.get), "rates": {}}, "auto": False})]


@check("units.price_anomalies", "units", "Non-positive or extreme prices")
def price_anomalies(df: pd.DataFrame, c: CheckContext) -> list[Issue]:
    pc = c.col("price", df)
    if not pc:
        return []
    p = pd.to_numeric(df[pc], errors="coerce")
    med = p.groupby(df["unique_id"]).transform("median")
    bad = (p <= 0) | (p > 5 * med) | (p < med / 5)
    if not bad.any():
        return []
    ids, n = series_list(df.loc[bad, "unique_id"])
    return [Issue(code="units.price_anomalies", family="units", severity="warning", n_rows=int(bad.sum()), n_series=n,
                  affected_series=ids, message=f"{int(bad.sum())} prices are <= 0 or 5x away from the series median")]
