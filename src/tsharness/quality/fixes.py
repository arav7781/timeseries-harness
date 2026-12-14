"""Data fixes. Each fix is pure: ``(df, spec, params, master) -> (new_df, log)``; the input is never mutated and
every fix is recorded as lineage on the new dataset version. The first fix that changes ``y`` keeps the original
values in ``y_raw`` so analysts can always compare before/after.
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

import numpy as np
import pandas as pd

from tsharness.data.schema import DatasetSpec, snap_to_freq
from tsharness.quality.checks.values import robust_resid_z

FixFn = Callable[[pd.DataFrame, DatasetSpec, dict[str, Any], pd.DataFrame | None], tuple[pd.DataFrame, dict[str, Any]]]
FIXES: dict[str, FixFn] = {}
DESTRUCTIVE = {"drop_series", "drop_rows"}

# safe execution order for autofix
ORDER = ["drop_rows", "dedupe", "drop_future", "resample", "align_periods", "convert_uom", "convert_currency",
         "stitch_supersession", "clip_negatives", "fill_missing", "fill_gaps", "impute_stockouts", "cap_outliers",
         "trim_last_period", "drop_series"]


def fix(name: str) -> Callable[[FixFn], FixFn]:
    def deco(fn: FixFn) -> FixFn:
        FIXES[name] = fn
        return fn

    return deco


def _keep_raw(df: pd.DataFrame) -> pd.DataFrame:
    if "y_raw" not in df.columns:
        df["y_raw"] = df["y"]
    return df


def _agg_map(df: pd.DataFrame, spec: DatasetSpec) -> dict[str, str]:
    agg: dict[str, str] = {}
    for col in df.columns:
        if col in ("unique_id", "ds"):
            continue
        if col in ("y", "y_raw", "returns"):
            agg[col] = "sum"
        elif col == spec.role("on_hand"):
            agg[col] = "last"
        elif col == spec.role("promo") or pd.api.types.is_bool_dtype(df[col]):
            agg[col] = "max"
        elif pd.api.types.is_numeric_dtype(df[col]):
            agg[col] = "mean"
        else:
            agg[col] = "first"
    return agg


@fix("drop_rows")
def drop_rows(df, spec, params, master):
    where = params.get("where", "ds_is_null")
    mask = df["ds"].isna() if where == "ds_is_null" else pd.Series(False, index=df.index)
    return df[~mask].copy(), {"dropped_rows": int(mask.sum())}


@fix("dedupe")
def dedupe(df, spec, params, master):
    strategy = params.get("strategy", "auto")
    n0 = len(df)
    out = df.drop_duplicates(keep="first")
    exact = n0 - len(out)
    conflicting = int(out.duplicated(["unique_id", "ds"]).sum())
    if conflicting:
        if strategy in ("auto", "sum"):
            out = out.groupby(["unique_id", "ds"], as_index=False, sort=True).agg(_agg_map(out, spec))
        elif strategy in ("first", "last"):
            out = out.drop_duplicates(["unique_id", "ds"], keep=strategy)
        elif strategy in ("max", "mean"):
            agg = _agg_map(out, spec) | {"y": strategy}
            out = out.groupby(["unique_id", "ds"], as_index=False).agg(agg)
    return out.sort_values(["unique_id", "ds"]).reset_index(drop=True), {
        "exact_duplicates_removed": exact, "conflicting_resolved": conflicting, "strategy": strategy}


@fix("align_periods")
def align_periods(df, spec, params, master):
    freq = params.get("freq") or spec.freq
    out = df.copy()
    snapped = snap_to_freq(out["ds"], freq)
    moved = int((snapped != out["ds"]).sum())
    out["ds"] = snapped
    collisions = int(out.duplicated(["unique_id", "ds"]).sum())
    if collisions:
        out = out.groupby(["unique_id", "ds"], as_index=False).agg(_agg_map(out, spec))
    return out.sort_values(["unique_id", "ds"]).reset_index(drop=True), {"rows_moved": moved, "merged": collisions, "freq": freq}


@fix("resample")
def resample(df, spec, params, master):
    freq = params.get("freq") or spec.freq
    out = df.copy()
    out["ds"] = out["ds"].dt.to_period(freq[0] if freq[0] in "MQ" else freq).dt.start_time if freq[0] in "MQ" else snap_to_freq(out["ds"], freq)
    out = out.groupby(["unique_id", "ds"], as_index=False).agg(_agg_map(out, spec))
    return out, {"freq": freq, "rows_after": len(out)}


@fix("drop_future")
def drop_future(df, spec, params, master):
    as_of = pd.Timestamp(params.get("as_of") or pd.Timestamp.today().normalize())
    mask = df["ds"] > as_of + pd.Timedelta(days=1)
    return df[~mask].copy(), {"dropped_rows": int(mask.sum()), "as_of": str(as_of.date())}


@fix("convert_uom")
def convert_uom(df, spec, params, master):
    uom = spec.role("uom")
    if not uom or uom not in df.columns:
        return df, {"skipped": "no uom column"}
    target = params.get("target", "EA")
    factors: dict[str, float] = {str(k): float(v) for k, v in (params.get("factors") or {}).items()}
    out = _keep_raw(df.copy())
    mask = out[uom].astype(str) != target
    if not mask.any():
        return out, {"converted_rows": 0}
    per_row = pd.Series(np.nan, index=out.index)
    if master is not None and "pack_size" in master.columns:
        key = next((c for c in reversed(spec.id_cols) if c in master.columns and c in out.columns), None)
        if key:
            pack = dict(zip(master[key].astype(str), master["pack_size"].astype(float)))
            per_row = out[key].astype(str).map(pack)
    for u, f in factors.items():
        per_row = per_row.where(~(out[uom].astype(str) == u), f)
    unresolved = int((mask & per_row.isna()).sum())
    conv = mask & per_row.notna()
    out.loc[conv, "y"] = out.loc[conv, "y"] * per_row[conv]
    price = spec.role("price")
    if price and price in out.columns:
        out.loc[conv, price] = out.loc[conv, price] / per_row[conv]
    out.loc[conv, uom] = target
    return out, {"converted_rows": int(conv.sum()), "unresolved_rows": unresolved, "target": target}


@fix("convert_currency")
def convert_currency(df, spec, params, master):
    cur, price = spec.role("currency"), spec.role("price")
    rates = {str(k): float(v) for k, v in (params.get("rates") or {}).items()}
    target = params.get("target", "USD")
    if not cur or not price or not rates:
        return df, {"skipped": "need currency+price roles and a rates table {CCY: rate_to_target}"}
    out = df.copy()
    r = out[cur].astype(str).map(rates).fillna(1.0)
    out[price] = out[price] * r
    n = int((out[cur].astype(str) != target).sum())
    out[cur] = target
    return out, {"converted_rows": n, "target": target}


@fix("stitch_supersession")
def stitch_supersession(df, spec, params, master):
    mapping: dict[str, str] = params.get("mapping") or {}
    if not mapping:
        return df, {"skipped": "empty mapping"}
    # follow chains A->B->C
    def final(u: str) -> str:
        seen = set()
        while u in mapping and u not in seen:
            seen.add(u)
            u = mapping[u]
        return u

    out = df.copy()
    old = out["unique_id"].isin(mapping)
    n_rows = int(old.sum())
    out.loc[old, "unique_id"] = out.loc[old, "unique_id"].map(final)
    # keep id columns consistent with the new unique_id
    if spec.id_cols != ["unique_id"]:
        parts = out.loc[old, "unique_id"].str.split(spec.id_sep, expand=True)
        for i, col in enumerate(spec.id_cols):
            if col in out.columns and i in parts.columns:
                out.loc[old, col] = parts[i]
    out = out.groupby(["unique_id", "ds"], as_index=False).agg(_agg_map(out, spec))
    return out, {"stitched_series": len(mapping), "rows_moved": n_rows, "chains": {k: final(k) for k in list(mapping)[:20]}}


@fix("clip_negatives")
def clip_negatives(df, spec, params, master):
    out = _keep_raw(df.copy())
    neg = out["y"] < 0
    if params.get("mode", "returns_column") == "returns_column":
        out["returns"] = out.get("returns", 0.0)
        out.loc[neg, "returns"] = -out.loc[neg, "y"]
    out.loc[neg, "y"] = 0.0
    return out, {"clipped_rows": int(neg.sum())}


@fix("fill_missing")
def fill_missing(df, spec, params, master):
    method = params.get("method", "interpolate")
    out = _keep_raw(df.copy().sort_values(["unique_id", "ds"]))
    na = out["y"].isna()
    if method == "zero":
        out.loc[na, "y"] = 0.0
    else:
        out["y"] = out.groupby("unique_id")["y"].transform(lambda s: s.interpolate(limit_direction="both"))
        out["y"] = out["y"].fillna(0.0)
    return out, {"filled_rows": int(na.sum()), "method": method}


@fix("fill_gaps")
def fill_gaps(df, spec, params, master):
    freq = params.get("freq") or spec.freq
    method = params.get("method", "auto")
    off = pd.tseries.frequencies.to_offset(freq)
    pieces = []
    added = 0
    static_cols = [c for c in df.columns if c not in ("unique_id", "ds", "y", "y_raw", "returns")
                   and c not in (spec.role("price"), spec.role("promo"), spec.role("on_hand"))]
    for uid, g in df.sort_values("ds").groupby("unique_id", sort=False):
        full = pd.date_range(g["ds"].min(), g["ds"].max(), freq=off)
        if len(full) == len(g):
            pieces.append(g)
            continue
        r = g.set_index("ds").reindex(full)
        r.index.name = "ds"
        missing = r["y"].isna() & r["unique_id"].isna()
        added += int(missing.sum())
        r["unique_id"] = uid
        for c in static_cols:
            if c in r.columns:
                r[c] = r[c].ffill().bfill()
        m = method
        if m == "auto":
            m = "interpolate" if (g["y"] > 0).mean() > 0.8 else "zero"
        if m == "interpolate":
            r["y"] = r["y"].interpolate(limit_direction="both")
        r["y"] = r["y"].fillna(0.0)
        for role in ("price", "on_hand"):
            col = spec.role(role)
            if col and col in r.columns:
                r[col] = r[col].ffill().bfill()
        pc = spec.role("promo")
        if pc and pc in r.columns:
            r[pc] = r[pc].fillna(0)
        r["gap_filled"] = missing
        pieces.append(r.reset_index())
    out = pd.concat(pieces, ignore_index=True)
    if "gap_filled" in out.columns:
        out["gap_filled"] = out["gap_filled"].fillna(False).astype(bool)
    return out.sort_values(["unique_id", "ds"]).reset_index(drop=True), {"periods_added": added, "method": method}


@fix("impute_stockouts")
def impute_stockouts(df, spec, params, master):
    oh = spec.role("on_hand")
    out = _keep_raw(df.copy().sort_values(["unique_id", "ds"]))
    if oh and oh in out.columns:
        cens = (out[oh].fillna(1) <= 0) & (out["y"].fillna(0) <= 0)
        basis = "zero sales with zero on-hand"
    elif params.get("heuristic"):
        min_run = int(params.get("min_run", 2))
        zero = out["y"].fillna(0) <= 0
        run_id = (zero != zero.groupby(out["unique_id"]).shift()).groupby(out["unique_id"]).cumsum()
        run_len = zero.groupby([out["unique_id"], run_id]).transform("sum")
        g = out.groupby("unique_id")["y"]
        eligible = (g.transform("mean") >= 5) & (zero.groupby(out["unique_id"]).transform("mean") <= 0.1)
        cens = zero & (run_len >= min_run) & eligible
        basis = f"heuristic: runs of >= {min_run} zero periods inside high-volume, rarely-zero series"
    else:
        return out, {"skipped": "no on_hand column (pass heuristic=true to impute zero runs)"}
    out["censored"] = cens
    window = int(params.get("window", 8))
    ref = out["y"].where(~cens)
    pc = spec.role("promo")
    if pc and pc in out.columns:
        ref = ref.where(out[pc].fillna(0) <= 0)
    est = ref.groupby(out["unique_id"]).transform(lambda s: s.rolling(window, min_periods=2, center=True).mean())
    est = est.fillna(ref.groupby(out["unique_id"]).transform("mean"))
    out.loc[cens, "y"] = est[cens].fillna(0.0).round(2)
    return out, {"imputed_rows": int(cens.sum()), "basis": basis,
                 "method": f"centred rolling mean of uncensored non-promo periods (window {window})"}


@fix("cap_outliers")
def cap_outliers(df, spec, params, master):
    z_thr = float(params.get("z", 6.0))
    out = _keep_raw(df.copy().sort_values(["unique_id", "ds"]))
    capped: set[Any] = set()
    passes = 0
    for passes in range(1, int(params.get("max_passes", 3)) + 1):
        valid = out["y"].notna()
        z = robust_resid_z(out[valid])
        bad_idx = [i for i in z.index[z.abs() > z_thr] if out.at[i, "y"] != 0]   # zeros: stockout fixes, not capping
        for role in ("promo", "event"):
            col = spec.role(role)
            if col and col in out.columns:
                bad_idx = [i for i in bad_idx if not (out.at[i, col] > 0 and 0 < z[i] < 2 * z_thr)]
        if not bad_idx:
            break
        med = out.groupby("unique_id")["y"].transform(lambda s: s.rolling(9, center=True, min_periods=3).median())
        out.loc[bad_idx, "y"] = med.loc[bad_idx]
        capped.update(bad_idx)
    out["outlier_capped"] = out.index.isin(list(capped))
    return out, {"capped_rows": len(capped), "passes": passes, "replacement": "centred rolling median (9 periods)"}


@fix("trim_last_period")
def trim_last_period(df, spec, params, master):
    last = df["ds"].max()
    mask = df["ds"] == last
    return df[~mask].copy(), {"dropped_period": str(last.date()), "rows": int(mask.sum())}


@fix("drop_series")
def drop_series(df, spec, params, master):
    ids = set(params.get("ids") or [])
    mask = df["unique_id"].isin(ids)
    return df[~mask].copy(), {"dropped_series": len(ids), "rows": int(mask.sum())}


def apply_fix(action: str, df: pd.DataFrame, spec: DatasetSpec, params: dict[str, Any] | None = None,
              master: pd.DataFrame | None = None) -> tuple[pd.DataFrame, dict[str, Any]]:
    if action not in FIXES:
        raise KeyError(f"unknown fix '{action}' (available: {sorted(FIXES)})")
    return FIXES[action](df, spec, params or {}, master)


def plan_autofix(issues: list[dict[str, Any]], include_manual: bool = False) -> list[dict[str, Any]]:
    """Ordered fix plan from issues. Only fixes marked ``auto`` unless ``include_manual``."""
    steps: dict[str, dict[str, Any]] = {}
    for i in issues:
        f = i.get("fix")
        if not f or (not f.get("auto") and not include_manual):
            continue
        a = f["action"]
        if a in steps and a == "stitch_supersession":
            steps[a]["params"]["mapping"].update(f["params"].get("mapping", {}))
        else:
            steps.setdefault(a, {"action": a, "params": dict(f.get("params") or {}), "issue": i["code"]})
    return sorted(steps.values(), key=lambda s: ORDER.index(s["action"]) if s["action"] in ORDER else 99)
