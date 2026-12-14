"""M5 (Walmart) real-world demo dataset.

Source: the M5 forecasting competition (Walmart unit sales for 3,049 items in 10 stores across CA/TX/WI,
2011-01-29 → 2016-05-22, with sell prices and an events/SNAP calendar), mirrored by Nixtla.

``prepare_m5`` downloads the archive once, extracts only the three files it needs, and builds a weekly subset:

  sales.parquet      date (Walmart week ending Friday), state, store, dept, item, units, price, promo, event, snap_days
  items.csv          item master: item, dept, cat, avg_price + planning parameters (see ASSUMPTIONS)
  positions.csv      store, item, on_hand, on_order (simulated — M5 has no inventory data)
  README.json        provenance, filters and the list of assumed vs. real columns

Real data quirks the harness should surface: items launching mid-history (leading zeros), intermittent
items, long zero runs (possible out-of-stocks), price changes, and a partial last week.
"""

from __future__ import annotations

import json
import urllib.request
import zipfile
from hashlib import sha1
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

M5_URL = "https://raw.githubusercontent.com/Nixtla/m5-forecasts/main/datasets/m5.zip"
NEEDED = ("sales_train_evaluation.csv", "calendar.csv", "sell_prices.csv")

ASSUMPTIONS = {
    "promo": "derived: 1 when the week's sell price is ≥5% below the item's trailing 13-week max price (M5 has no promo flag)",
    "lead_time_weeks": "assumed for the demo (1–3 weeks, deterministic per item); M5 has no supplier data",
    "lead_time_std_weeks": "assumed 0.5 week",
    "unit_cost": "assumed 65% of the average sell price",
    "pack_size / moq": "assumed case packs of 6/12/24 and MOQ of 0/1 case",
    "positions.on_hand": "simulated: 0.5–7 weeks of the last 4 weeks' average sales (a few items 30–45 weeks = overstock), seeded",
    "positions.on_order": "simulated: ~40% of items have one lead time of demand in transit",
}


def _h(s: str, mod: int) -> int:
    return int(sha1(s.encode()).hexdigest(), 16) % mod


def download_m5(raw_dir: str | Path, url: str = M5_URL, progress: Any = None) -> Path:
    """Download (once) and extract only the needed CSVs into ``raw_dir``. Archive members are matched by exact
    basename, so nothing outside ``raw_dir`` can be written."""
    raw = Path(raw_dir)
    raw.mkdir(parents=True, exist_ok=True)
    if all((raw / f).exists() for f in NEEDED):
        return raw
    zpath = raw / "m5.zip"
    if not zpath.exists():
        if progress:
            progress(f"downloading M5 (~50 MB) from {url}")
        tmp = zpath.with_suffix(".part")
        urllib.request.urlretrieve(url, tmp)  # noqa: S310 - fixed https URL
        tmp.replace(zpath)
    with zipfile.ZipFile(zpath) as z:
        for info in z.infolist():
            name = Path(info.filename).name
            if name in NEEDED and not (raw / name).exists():
                with z.open(info) as src, open(raw / name, "wb") as dst:
                    while chunk := src.read(1 << 20):
                        dst.write(chunk)
    return raw


def build_weekly_subset(raw_dir: str | Path, states: tuple[str, ...] = ("CA", "TX"), depts: tuple[str, ...] = ("FOODS_3",),
                        top_items: int = 12, extra_items: int = 3, seed: int = 11) -> dict[str, pd.DataFrame]:
    import duckdb

    raw = Path(raw_dir)
    con = duckdb.connect()
    st = ",".join(f"'{s}'" for s in states)
    dp = ",".join(f"'{d}'" for d in depts)
    sales_csv, cal_csv, price_csv = (str(raw / f) for f in NEEDED)
    wide = con.execute(f"SELECT * FROM read_csv_auto('{sales_csv}') WHERE state_id IN ({st}) AND dept_id IN ({dp})").df()
    dcols = [c for c in wide.columns if c.startswith("d_")]
    wide["total"] = wide[dcols].sum(axis=1)
    tot = wide.groupby("item_id")["total"].sum().sort_values(ascending=False)
    rng = np.random.default_rng(seed)
    chosen = list(tot.index[:top_items])
    rest = list(tot.index[top_items:])
    if extra_items and rest:
        chosen += [str(x) for x in rng.choice(rest, size=min(extra_items, len(rest)), replace=False)]
    wide = wide[wide["item_id"].isin(chosen)]
    long = wide.melt(id_vars=["item_id", "dept_id", "cat_id", "store_id", "state_id"], value_vars=dcols, var_name="d", value_name="units")
    cal = pd.read_csv(cal_csv, na_values=["NA"], keep_default_na=True)
    if "d" not in cal.columns:                       # Nixtla mirror: rows are d_1, d_2, ... in order
        cal["d"] = [f"d_{i + 1}" for i in range(len(cal))]
    cal = cal[["date", "wm_yr_wk", "d", "event_name_1", "snap_CA", "snap_TX", "snap_WI"]]
    cal["date"] = pd.to_datetime(cal["date"])
    long = long.merge(cal, on="d", how="left")
    long["snap"] = np.select([long["state_id"] == "CA", long["state_id"] == "TX"], [long["snap_CA"], long["snap_TX"]], long["snap_WI"])
    long["event"] = long["event_name_1"].notna().astype(int)
    wk = (long.groupby(["state_id", "store_id", "dept_id", "cat_id", "item_id", "wm_yr_wk"], as_index=False)
          .agg(units=("units", "sum"), date_end=("date", "max"), days=("date", "nunique"), event=("event", "max"), snap_days=("snap", "sum")))
    prices = con.execute(
        f"SELECT store_id, item_id, wm_yr_wk, sell_price FROM read_csv_auto('{price_csv}') "
        f"WHERE item_id IN ({','.join(repr(i) for i in chosen)})").df()
    wk = wk.merge(prices, on=["store_id", "item_id", "wm_yr_wk"], how="left")
    # Walmart weeks run Saturday→Friday; stamp each week with its Friday (the last week of the data is partial)
    wk["date"] = wk["date_end"] + pd.to_timedelta((4 - wk["date_end"].dt.weekday) % 7, unit="D")
    wk = wk.sort_values(["store_id", "item_id", "date"]).reset_index(drop=True)
    roll_max = wk.groupby(["store_id", "item_id"])["sell_price"].transform(lambda s: s.rolling(13, min_periods=1).max())
    wk["promo"] = ((wk["sell_price"] <= 0.95 * roll_max) & wk["sell_price"].notna()).astype(int)
    sales = wk.rename(columns={"state_id": "state", "store_id": "store", "dept_id": "dept", "cat_id": "cat", "item_id": "item",
                               "sell_price": "price"})[["date", "state", "store", "dept", "item", "units", "price", "promo", "event", "snap_days"]]
    # leading weeks before an item's first price are "not yet launched" — drop them (real M5 practice)
    first_price = sales[sales["price"].notna()].groupby(["store", "item"])["date"].min().rename("launch")
    sales = sales.merge(first_price, on=["store", "item"], how="inner")
    sales = sales[sales["date"] >= sales["launch"]].drop(columns="launch").reset_index(drop=True)
    sales["units"] = sales["units"].astype(float)

    items = (sales.groupby(["item"], as_index=False).agg(dept=("dept", "first"), avg_price=("price", "mean")))
    items["cat"] = items["dept"].str.rsplit("_", n=1).str[0]
    items["avg_price"] = items["avg_price"].round(2)
    items["unit_cost"] = (items["avg_price"] * 0.65).round(2)
    items["lead_time_weeks"] = items["item"].map(lambda s: float(1 + _h(s, 3)))
    items["lead_time_std_weeks"] = 0.5
    items["pack_size"] = items["item"].map(lambda s: [6, 12, 24][_h(s + "p", 3)])
    items["moq"] = items.apply(lambda r: [0, r["pack_size"]][_h(r["item"] + "m", 2)], axis=1)

    # simulated positions: mostly healthy cover, some items low (open order in transit or not), a few overstocked
    full = sales[sales["date"] < sales["date"].max()]           # ignore the partial last week
    last4 = full[full["date"] > full["date"].max() - pd.Timedelta(weeks=4)].groupby(["store", "item"])["units"].mean()
    pos = last4.rename("avg").reset_index().merge(items[["item", "lead_time_weeks"]], on="item")
    cover = rng.choice([0.5, 1.0, 1.5, 2.5, 3.5, 5.0, 7.0], size=len(pos), p=[0.08, 0.12, 0.15, 0.25, 0.2, 0.12, 0.08])
    over = rng.choice(len(pos), size=max(1, len(pos) // 30), replace=False)
    cover[over] = rng.uniform(30, 45, len(over))
    pos["on_hand"] = np.round(pos["avg"] * cover)
    in_transit = rng.random(len(pos)) < 0.4
    pos["on_order"] = np.where(in_transit, np.round(pos["avg"] * pos["lead_time_weeks"]), 0.0)
    positions = pos[["store", "item", "on_hand", "on_order"]]
    return {"sales": sales, "items": items, "positions": positions}


def prepare_m5(out_dir: str | Path, raw_dir: str | Path | None = None, states: tuple[str, ...] = ("CA", "TX"),
               depts: tuple[str, ...] = ("FOODS_3",), top_items: int = 12, extra_items: int = 3, progress: Any = None) -> dict[str, str]:
    out = Path(out_dir)
    raw = Path(raw_dir) if raw_dir else out / "raw"
    download_m5(raw, progress=progress)
    if progress:
        progress("building weekly subset")
    frames = build_weekly_subset(raw, states, depts, top_items, extra_items)
    out.mkdir(parents=True, exist_ok=True)
    paths = {"sales": out / "sales.parquet", "items": out / "items.csv", "positions": out / "positions.csv", "readme": out / "README.json"}
    frames["sales"].to_parquet(paths["sales"], index=False)
    frames["items"].to_csv(paths["items"], index=False)
    frames["positions"].to_csv(paths["positions"], index=False)
    s = frames["sales"]
    paths["readme"].write_text(json.dumps({
        "dataset": "M5 Forecasting (Walmart), weekly subset",
        "source": M5_URL,
        "license_note": "M5 competition data (Kaggle / University of Nicosia); for research and demo use",
        "filters": {"states": list(states), "depts": list(depts), "top_items": top_items, "extra_random_items": extra_items},
        "series": int(s.groupby(["store", "item"]).ngroups), "rows": int(len(s)),
        "date_range": [str(s["date"].min().date()), str(s["date"].max().date())], "frequency": "W-FRI (Walmart week ending Friday)",
        "hierarchy": ["state", "store", "item"],
        "real_columns": ["date", "state", "store", "dept", "item", "units", "price", "event", "snap_days"],
        "assumptions": ASSUMPTIONS,
    }, indent=2))
    return {k: str(v) for k, v in paths.items()}
