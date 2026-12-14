"""Schema/contract and time-index checks."""

from __future__ import annotations

import numpy as np
import pandas as pd

from tsharness.data.schema import snap_to_freq
from tsharness.quality.base import CheckContext, Issue, check, series_list


# --- schema & contracts --------------------------------------------------------------------------------
@check("schema.required_columns", "schema", "Required canonical and role columns are present")
def required_columns(df: pd.DataFrame, c: CheckContext) -> list[Issue]:
    missing = [x for x in ("unique_id", "ds", "y") if x not in df.columns]
    missing += [f"{role}:{col}" for role, col in c.spec.roles.items() if col not in df.columns]
    if not missing:
        return []
    return [Issue(code="schema.required_columns", family="schema", severity="error",
                  message=f"missing columns: {missing}", evidence={"missing": missing})]


@check("schema.unparseable", "schema", "Timestamps that could not be parsed")
def unparseable(df: pd.DataFrame, c: CheckContext) -> list[Issue]:
    bad = df["ds"].isna()
    if not bad.any():
        return []
    ids, n = series_list(df.loc[bad, "unique_id"])
    return [Issue(code="schema.unparseable", family="schema", severity="error", n_rows=int(bad.sum()), n_series=n,
                  affected_series=ids, message=f"{int(bad.sum())} rows have unparseable dates",
                  fix={"action": "drop_rows", "params": {"where": "ds_is_null"}, "auto": True})]


@check("schema.drift", "schema", "Columns or dtypes changed versus the previous snapshot")
def schema_drift(df: pd.DataFrame, c: CheckContext) -> list[Issue]:
    if c.previous is None:
        return []
    prev, cur = set(c.previous.columns), set(df.columns)
    added, removed = sorted(cur - prev), sorted(prev - cur)
    changed = [col for col in cur & prev if str(df[col].dtype) != str(c.previous[col].dtype)]
    if not (added or removed or changed):
        return []
    sev = "error" if removed else "warning"
    return [Issue(code="schema.drift", family="schema", severity=sev,
                  message=f"schema changed vs previous load: +{added} -{removed} dtype~{changed}",
                  evidence={"added": added, "removed": removed, "dtype_changed": changed})]


@check("contract.violation", "schema", "Data contract rules (required, unique, min/max, allowed, nullable)")
def contract_violation(df: pd.DataFrame, c: CheckContext) -> list[Issue]:
    if not c.contract:
        return []
    out: list[Issue] = []
    k = c.contract
    for col in k.get("required", []):
        if col not in df.columns:
            out.append(Issue(code="contract.required", family="schema", severity="error", message=f"contract requires column '{col}'"))
    uniq = k.get("unique")
    if uniq and all(u in df.columns for u in uniq):
        d = int(df.duplicated(uniq).sum())
        if d:
            out.append(Issue(code="contract.unique", family="schema", severity="error", n_rows=d,
                             message=f"{d} rows violate uniqueness on {uniq}"))
    for col, rule in (k.get("columns") or {}).items():
        if col not in df.columns:
            continue
        s = df[col]
        viol = pd.Series(False, index=df.index)
        if "min" in rule:
            viol |= pd.to_numeric(s, errors="coerce") < rule["min"]
        if "max" in rule:
            viol |= pd.to_numeric(s, errors="coerce") > rule["max"]
        if "allowed" in rule:
            viol |= ~s.isin(rule["allowed"]) & s.notna()
        if rule.get("nullable") is False:
            viol |= s.isna()
        n = int(viol.sum())
        if n:
            ids, ns = series_list(df.loc[viol, "unique_id"])
            out.append(Issue(code="contract.column", family="schema", severity=rule.get("severity", "error"), n_rows=n,
                             n_series=ns, affected_series=ids, message=f"{n} rows violate contract on '{col}': {rule}"))
    return out


# --- time index ----------------------------------------------------------------------------------------
@check("time.duplicates", "time", "Duplicate (series, period) rows")
def duplicates(df: pd.DataFrame, c: CheckContext) -> list[Issue]:
    dup = df.duplicated(["unique_id", "ds"], keep=False)
    if not dup.any():
        return []
    exact = int(df.duplicated(keep="first").sum())
    conflicting = int(df.duplicated(["unique_id", "ds"], keep="first").sum()) - exact
    ids, n = series_list(df.loc[dup, "unique_id"])
    return [Issue(code="time.duplicates", family="time", severity="error",
                  n_rows=exact + conflicting, n_series=n, affected_series=ids,
                  message=f"{exact} exact duplicate rows (feed loaded twice) and {conflicting} conflicting rows "
                          "for the same series+period",
                  evidence={"exact": exact, "conflicting": conflicting},
                  fix={"action": "dedupe", "params": {"strategy": "auto"}, "auto": True})]


@check("time.misaligned", "time", "Timestamps not on the period anchor (e.g. Monday instead of Sunday)")
def misaligned(df: pd.DataFrame, c: CheckContext) -> list[Issue]:
    if not c.freq or df["ds"].isna().all():
        return []
    ds = df["ds"].dropna()
    snapped = snap_to_freq(ds, c.freq)
    off = ds != snapped
    has_time = (ds != ds.dt.normalize())
    bad = off | has_time
    if not bad.any():
        return []
    ids, n = series_list(df.loc[bad[bad].index, "unique_id"])
    return [Issue(code="time.misaligned", family="time", severity="warning", n_rows=int(bad.sum()), n_series=n,
                  affected_series=ids,
                  message=f"{int(bad.sum())} rows are not aligned to the '{c.freq}' period anchor "
                          f"(timezone/day-offset or mixed week definitions)",
                  fix={"action": "align_periods", "params": {"freq": c.freq}, "auto": True})]


@check("time.gaps", "time", "Missing periods inside a series' active range")
def gaps(df: pd.DataFrame, c: CheckContext) -> list[Issue]:
    if not c.freq:
        return []
    d = df.dropna(subset=["ds"])[["unique_id", "ds"]].copy()
    d["ds"] = snap_to_freq(d["ds"], c.freq)
    d = d.drop_duplicates()
    off = pd.tseries.frequencies.to_offset(c.freq)
    rng = d.groupby("unique_id")["ds"].agg(["min", "max", "count"])
    expected = rng.apply(lambda r: len(pd.date_range(r["min"], r["max"], freq=off)), axis=1)
    missing = (expected - rng["count"]).clip(lower=0)
    bad = missing[missing > 0]
    if bad.empty:
        return []
    ids, n = series_list(bad.index)
    return [Issue(code="time.gaps", family="time", severity="warning", n_rows=int(bad.sum()), n_series=n,
                  affected_series=ids, message=f"{int(bad.sum())} missing periods across {n} series",
                  evidence={"worst": {k: int(v) for k, v in bad.sort_values(ascending=False).head(10).items()}},
                  fix={"action": "fill_gaps", "params": {"method": "auto"}, "auto": True})]


@check("time.irregular_frequency", "time", "Series with a different grain than the dataset (mixed daily/weekly/monthly)")
def irregular(df: pd.DataFrame, c: CheckContext) -> list[Issue]:
    if not c.freq:
        return [Issue(code="time.irregular_frequency", family="time", severity="error",
                      message="could not infer a regular frequency for the dataset")]
    odd = []
    for uid, g in df.dropna(subset=["ds"]).groupby("unique_id"):
        if len(g) < 6:
            continue
        diffs = np.diff(np.sort(g["ds"].unique()).astype("datetime64[D]").astype(int))
        med = float(np.median(diffs)) if len(diffs) else 0
        ref = {"W": 7, "D": 1, "M": 30.4, "Q": 91.3}.get(c.freq[0].upper(), med)
        if med and abs(med - ref) / ref > 0.5:
            odd.append(uid)
    if not odd:
        return []
    ids, n = series_list(odd)
    return [Issue(code="time.irregular_frequency", family="time", severity="error", n_series=n, affected_series=ids,
                  message=f"{n} series are reported at a different grain than '{c.freq}'",
                  fix={"action": "resample", "params": {"freq": c.freq}, "auto": False})]


@check("time.future_dates", "time", "Rows dated after the as-of date")
def future_dates(df: pd.DataFrame, c: CheckContext) -> list[Issue]:
    as_of = c.as_of or pd.Timestamp.today().normalize()
    bad = df["ds"] > as_of + pd.Timedelta(days=1)
    if not bad.any():
        return []
    ids, n = series_list(df.loc[bad, "unique_id"])
    return [Issue(code="time.future_dates", family="time", severity="error", n_rows=int(bad.sum()), n_series=n,
                  affected_series=ids, message=f"{int(bad.sum())} rows are dated after {as_of.date()}",
                  fix={"action": "drop_future", "params": {"as_of": str(as_of.date())}, "auto": True})]


@check("time.partial_last_period", "time", "Last period looks incomplete (partial load)")
def partial_last(df: pd.DataFrame, c: CheckContext) -> list[Issue]:
    tot = df.groupby("ds").agg(y=("y", "sum"), n=("unique_id", "nunique")).sort_index()
    if len(tot) < 10:
        return []
    last, hist = tot.iloc[-1], tot.iloc[-9:-1]
    ratio = last["y"] / max(hist["y"].median(), 1e-9)
    low_cov = last["n"] < 0.9 * hist["n"].median()
    # systemic drop: most series are simultaneously below their own recent median (a calendar cut, not demand)
    piv = df.pivot_table(index="ds", columns="unique_id", values="y", aggfunc="sum").sort_index()
    recent = piv.iloc[-9:-1].median()
    active = recent > 0
    share_down = float((piv.iloc[-1][active] < 0.7 * recent[active]).mean()) if active.any() else 0.0
    if not ((ratio < 0.5 and low_cov) or (ratio < 0.65 and share_down >= 0.8)):
        return []
    return [Issue(code="time.partial_last_period", family="time", severity="warning", n_rows=int(last["n"]),
                  evidence={"volume_vs_typical": round(float(ratio), 3), "share_of_series_down": round(share_down, 3),
                            "series_reporting": int(last["n"]), "typical_series": int(hist["n"].median())},
                  message=f"last period {tot.index[-1].date()} has {ratio:.0%} of typical volume with {share_down:.0%} of "
                          f"series down at once ({int(last['n'])} of typical {int(hist['n'].median())} reporting) — "
                          "almost certainly an incomplete period (partial load or calendar cut), not a demand drop",
                  fix={"action": "trim_last_period", "params": {}, "auto": True})]
