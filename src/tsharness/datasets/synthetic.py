"""Synthetic retail supply-chain dataset with *known* injected data-quality problems.

Weekly unit sales for region -> store -> SKU with trend, yearly seasonality, price/promo effects, intermittent
items and real stockouts — then the messy reality of production feeds is injected on top:
duplicate rows, missing weeks, negative returns, a unit-of-measure switch (cases instead of eaches), SKU
supersession (old SKU replaced by a new one), data-entry spikes and rows dated a day off.

``generate_retail()`` returns the messy feed, item master, store hierarchy, inventory parameters and a manifest
of every injected issue (used by tests and by the demo to prove the Data Steward finds them).
"""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd


@dataclass
class SyntheticData:
    sales: pd.DataFrame
    items: pd.DataFrame
    stores: pd.DataFrame
    issues: dict[str, Any] = field(default_factory=dict)
    clean: pd.DataFrame | None = None

    def save(self, out_dir: str | Path) -> dict[str, str]:
        out = Path(out_dir)
        out.mkdir(parents=True, exist_ok=True)
        paths = {
            "sales": out / "retail_sales.parquet",
            "sales_csv": out / "retail_sales.csv",
            "items": out / "items.csv",
            "stores": out / "stores.csv",
        }
        self.sales.to_parquet(paths["sales"], index=False)
        self.sales.to_csv(paths["sales_csv"], index=False)
        self.items.to_csv(paths["items"], index=False)
        self.stores.to_csv(paths["stores"], index=False)
        import json

        (out / "injected_issues.json").write_text(json.dumps(self.issues, indent=2, default=str))
        return {k: str(v) for k, v in paths.items()}


def generate_retail(
    seed: int = 7,
    n_weeks: int = 156,
    start: str = "2023-01-01",
    regions: tuple[str, ...] = ("North", "South", "West"),
    stores_per_region: int = 2,
    n_skus: int = 8,
    inject_issues: bool = True,
) -> SyntheticData:
    rng = np.random.default_rng(seed)
    dates = pd.date_range(start, periods=n_weeks, freq="W-SUN")
    t = np.arange(n_weeks)

    stores = []
    for r in regions:
        for k in range(stores_per_region):
            stores.append({"store": f"{r[0]}{k + 1}", "region": r, "store_size": float(rng.choice([0.8, 1.0, 1.3]))})
    stores_df = pd.DataFrame(stores)

    cats = ["Beverages", "Snacks", "Household", "Personal Care"]
    items = []
    for i in range(n_skus):
        sku = f"SKU-{i + 1:02d}"
        intermittent = i >= n_skus - 2
        items.append({
            "sku": sku,
            "category": cats[i % len(cats)],
            "brand": f"Brand{chr(65 + i % 3)}",
            "base_price": round(float(rng.uniform(2, 15)), 2),
            "unit_cost": 0.0,
            "pack_size": int(rng.choice([6, 12, 24])),
            "lead_time_weeks": float(rng.choice([1, 2, 3])),
            "lead_time_std_weeks": 0.5,
            "moq": int(rng.choice([0, 12, 24])),
            "base_level": float(rng.uniform(0.4, 1.5) if intermittent else rng.uniform(25, 120)),
            "intermittent": intermittent,
            "successor": "",
        })
    items_df = pd.DataFrame(items)
    items_df["unit_cost"] = (items_df["base_price"] * 0.6).round(2)

    # promo calendar per (region, sku)
    promo = {(r, it["sku"]): (rng.random(n_weeks) < 0.08) for r in regions for it in items}

    rows = []
    for st in stores:
        for it in items:
            lvl = it["base_level"] * st["store_size"]
            trend = 1 + rng.uniform(-0.002, 0.004) * t
            phase = (cats.index(it["category"]) / len(cats)) * 2 * np.pi
            season = 1 + (0.0 if it["intermittent"] else 0.25) * np.sin(2 * np.pi * t / 52 + phase)
            pr = promo[(st["region"], it["sku"])]
            price = it["base_price"] * np.where(pr, 0.8, 1.0) * rng.normal(1, 0.01, n_weeks)
            elasticity = (price / it["base_price"]) ** -1.5
            lam = np.clip(lvl * trend * season * elasticity, 0.01, None)
            units = rng.poisson(lam).astype(float)
            # inventory + genuine stockouts (censored demand: sales 0 because shelf empty)
            on_hand = np.maximum(0, rng.normal(lam * 2.5, lam * 0.4)).round()
            if not it["intermittent"] and rng.random() < 0.35:
                s0 = int(rng.integers(20, n_weeks - 10))
                ln = int(rng.integers(2, 4))
                on_hand[s0 : s0 + ln] = 0
                units[s0 : s0 + ln] = 0
            for j in range(n_weeks):
                rows.append({
                    "date": dates[j], "region": st["region"], "store": st["store"], "sku": it["sku"],
                    "units": units[j], "price": round(float(price[j]), 2), "promo": int(pr[j]),
                    "on_hand": float(on_hand[j]), "uom": "EA",
                })
    sales = pd.DataFrame(rows)
    clean = sales.copy()
    issues: dict[str, Any] = {}

    if inject_issues:
        smooth_skus = [it["sku"] for it in items if not it["intermittent"]]
        keys = sales[["region", "store", "sku"]].drop_duplicates().values.tolist()
        smooth_keys = [k for k in keys if k[2] in smooth_skus]

        # 1) SKU supersession: SKU-07 replaced by SKU-17 from week 100 on (same level, new pack design)
        old, new = "SKU-07", "SKU-17"
        cut = dates[min(100, int(n_weeks * 0.64))]
        if old in set(sales["sku"]):
            m = (sales["sku"] == old) & (sales["date"] >= cut)
            sales.loc[m, "sku"] = new
            items_df.loc[items_df["sku"] == old, "successor"] = new
            new_row = items_df[items_df["sku"] == old].iloc[0].to_dict() | {"sku": new, "successor": ""}
            items_df = pd.concat([items_df, pd.DataFrame([new_row])], ignore_index=True)
            issues["supersession"] = {"old": old, "new": new, "from": str(cut.date())}

        # 2) unit-of-measure switch: one series reports cases (÷ pack) from week 120
        r, s, k = smooth_keys[2]
        pack = int(items_df.loc[items_df["sku"] == k, "pack_size"].iloc[0])
        m = (sales["region"] == r) & (sales["store"] == s) & (sales["sku"] == k) & (sales["date"] >= dates[min(120, int(n_weeks * 0.77))])
        sales.loc[m, "units"] = np.round(sales.loc[m, "units"] / pack, 1)
        sales.loc[m, "price"] = np.round(sales.loc[m, "price"] * pack, 2)  # case price
        sales.loc[m, "uom"] = "CS"
        issues["uom_switch"] = {"series": f"{r}/{s}/{k}", "from": str(dates[min(120, int(n_weeks * 0.77))].date()), "factor": pack}

        # 3) data-entry spikes
        spikes = []
        for r, s, k in [smooth_keys[5], smooth_keys[9]]:
            idx = sales.index[(sales["region"] == r) & (sales["store"] == s) & (sales["sku"] == k)][60]
            sales.loc[idx, "units"] = sales.loc[idx, "units"] * 10 + 500
            spikes.append(f"{r}/{s}/{k}")
        issues["spikes"] = spikes

        # 4) negative returns
        neg_idx = rng.choice(sales.index[sales["units"] > 3], size=4, replace=False)
        sales.loc[neg_idx, "units"] = -sales.loc[neg_idx, "units"].clip(upper=5)
        issues["negatives"] = 4

        # 5) rows dated a day late (Monday instead of Sunday)
        r, s, k = smooth_keys[4]
        sel = sales.index[(sales["region"] == r) & (sales["store"] == s) & (sales["sku"] == k)][30:40]
        sales.loc[sel, "date"] = sales.loc[sel, "date"] + pd.Timedelta(days=1)
        issues["misaligned_dates"] = {"series": f"{r}/{s}/{k}", "rows": len(sel)}

        # 6) missing weeks
        gap_series = []
        for r, s, k in [smooth_keys[7], smooth_keys[11], smooth_keys[13]]:
            ix = sales.index[(sales["region"] == r) & (sales["store"] == s) & (sales["sku"] == k)]
            sales = sales.drop(ix[[40, 41]])
            gap_series.append(f"{r}/{s}/{k}")
        issues["gaps"] = gap_series

        # 7) duplicated rows (feed loaded twice)
        dup = sales.sample(8, random_state=seed)
        sales = pd.concat([sales, dup], ignore_index=True)
        issues["duplicates"] = 8

        # genuine stockouts already present in the clean data
        issues["stockout_rows"] = int(((clean["on_hand"] == 0) & (clean["units"] == 0)).sum())

    sales = sales.sort_values(["region", "store", "sku", "date"]).reset_index(drop=True)
    items_df = items_df.drop(columns=["base_level"])
    return SyntheticData(sales=sales, items=items_df, stores=stores_df, issues=issues, clean=clean)
