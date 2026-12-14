"""Supply disruption response: time-phased inventory projection, impact of a disruption versus baseline, and a
costed mitigation plan (rebalance stock between locations, alternate supplier, expedite, allocate).

Projection per item-location, weekly buckets, lost-sales logic:
    available_t = on_hand_{t-1} + receipts_t;  served_t = min(available_t, demand_t);  short_t = demand_t - served_t
Open supply comes from open POs in the document store (ack-promised date > ship-notice delivery date > requested date).
"""

from __future__ import annotations

from collections import defaultdict
from datetime import date, timedelta
from typing import Any, Literal

import numpy as np
import pandas as pd
from pydantic import BaseModel

from tsharness.network.objects import DocType, is_issued
from tsharness.network.registry import DocumentStore, PartnerRegistry

DISRUPTION_TYPES = {
    "supplier_delay": "All open supply from a supplier arrives `delay_days` later (e.g. a plant problem or port congestion).",
    "supplier_outage": "A supplier ships nothing between `start` and `end`; anything due in that window arrives after it.",
    "capacity_cut": "A supplier can only deliver (1 - pct) of what is due between `start` and `end`.",
    "lane_delay": "Shipments into given locations are delayed by `delay_days` (carrier / lane problem).",
    "demand_surge": "Demand for given items/locations rises by `pct` between `start` and `end`.",
    "quality_hold": "A share `pct` of on-hand stock of given items is quarantined (quality or suspect-product hold).",
}
MITIGATIONS = {
    "rebalance": "Transfer surplus stock of the same item from another location (cheapest, fastest).",
    "alternate_supplier": "Order from another contracted supplier for this item (price premium, its lead time).",
    "expedite": "Pay to expedite the delayed open orders (premium freight / priority production).",
    "allocate": "Remaining shortage: allocate constrained supply to priority customers and inform others.",
}


class Disruption(BaseModel):
    type: Literal["supplier_delay", "supplier_outage", "capacity_cut", "lane_delay", "demand_surge", "quality_hold"]
    partner: str | None = None
    items: list[str] | None = None
    locations: list[str] | None = None
    delay_days: int = 0
    pct: float = 0.0
    start: date | None = None
    end: date | None = None
    description: str = ""


class MitigationConfig(BaseModel):
    transfer_days: int = 3
    transfer_cost_per_unit: float = 0.4
    expedite_cost_pct: float = 0.15
    expedite_recovery_pct: float = 0.6
    default_price: float = 10.0
    horizon_weeks: int = 12


def _parts(uid: str) -> tuple[str, str | None]:
    p = str(uid).split("/")
    return p[-1], (p[-2] if len(p) > 1 else None)


def open_supply(store: DocumentStore) -> pd.DataFrame:
    """Open PO quantity per (PO, partner, item, location) with the best-known expected arrival date.

    Remaining = confirmed (acknowledged, else ordered) − received. A line whose every shipped unit has been
    received is closed even if short (the supplier short-closed it); in-transit and unshipped quantities stay open.
    """
    rows = []
    received: dict[tuple[str, str], float] = defaultdict(float)
    for d in store.find(DocType.RECEIPT):
        for ln in d.lines:
            received[(ln.ref_po or d.ref_po or "", ln.item or "")] += ln.qty
    shipped: dict[tuple[str, str], float] = defaultdict(float)
    asn_date: dict[tuple[str, str], date] = {}
    for d in store.find(DocType.ASN):
        for ln in d.lines:
            key = (ln.ref_po or d.ref_po or "", ln.item or "")
            shipped[key] += ln.qty
            if d.delivery_date:
                asn_date[key] = d.delivery_date
    confirmed: dict[tuple[str, str], float] = {}
    promised: dict[tuple[str, str], date] = {}
    for d in store.find(DocType.PO_ACK):
        for ln in d.lines:
            key = (d.ref_po or "", ln.item or "")
            confirmed[key] = 0.0 if ln.status == "rejected" else ln.qty
            if ln.promised_date and ln.status != "rejected":
                promised[key] = ln.promised_date
    for po in store.find(DocType.PURCHASE_ORDER):
        if not is_issued(po) or po.status in ("closed",):
            continue
        for ln in po.lines:
            key = (po.number, ln.item or "")
            rec = received.get(key, 0.0)
            if rec > 0 and shipped.get(key, 0.0) <= rec + 1e-9:
                continue  # everything shipped has arrived: closed (short-closed if below confirmed)
            remaining = confirmed.get(key, ln.qty) - rec
            if remaining <= 1e-9:
                continue
            exp = asn_date.get(key) or promised.get(key) or po.requested_date or po.issue_date
            rows.append({"po": po.number, "partner": po.receiver, "item": ln.item, "location": ln.location or po.extra.get("location"),
                         "qty": remaining, "expected": exp, "unit_price": ln.unit_price, "in_transit": key in asn_date,
                         "date_source": "asn" if key in asn_date else "ack" if key in promised else "requested"})
    return pd.DataFrame(rows, columns=["po", "partner", "item", "location", "qty", "expected", "unit_price", "in_transit", "date_source"])


def _receipts_by_uid(supply: pd.DataFrame, fc: pd.DataFrame) -> pd.DataFrame:
    """Map supply lines to unique_ids (split by forecast share when a PO line has no location)."""
    if supply.empty:
        return pd.DataFrame(columns=["unique_id", "expected", "qty", "partner", "po", "item"])
    share = fc.groupby("unique_id")["yhat"].sum()
    by_item: dict[str, list[tuple[str, str | None, float]]] = defaultdict(list)
    for uid, v in share.items():
        it, loc = _parts(str(uid))
        by_item[it].append((str(uid), loc, float(v)))
    rows = []
    for r in supply.itertuples(index=False):
        cands = by_item.get(r.item, [])
        if not cands:
            continue
        exact = [c for c in cands if r.location and c[1] == r.location]
        if exact:
            rows.append({"unique_id": exact[0][0], "expected": r.expected, "qty": r.qty, "partner": r.partner, "po": r.po, "item": r.item})
            continue
        tot = sum(c[2] for c in cands) or len(cands)
        for uid, _, v in cands:
            rows.append({"unique_id": uid, "expected": r.expected, "qty": r.qty * ((v / tot) if tot else 1 / len(cands)),
                         "partner": r.partner, "po": r.po, "item": r.item})
    return pd.DataFrame(rows)


def project(fc: pd.DataFrame, on_hand: dict[str, float], receipts: pd.DataFrame, start: date, weeks: int) -> pd.DataFrame:
    """Weekly projection per unique_id. fc: unique_id, ds, yhat (weekly); receipts: unique_id, expected, qty."""
    fc = fc.copy()
    fc["w"] = ((pd.to_datetime(fc["ds"]) - pd.Timestamp(start)).dt.days // 7).astype(int)
    fc = fc[(fc["w"] >= 0) & (fc["w"] < weeks)]
    dem = fc.groupby(["unique_id", "w"])["yhat"].sum()
    rec = pd.Series(dtype=float)
    if len(receipts):
        r = receipts.copy()
        r["w"] = ((pd.to_datetime(r["expected"]) - pd.Timestamp(start)).dt.days // 7).clip(lower=0).astype(int)
        r = r[r["w"] < weeks]
        rec = r.groupby(["unique_id", "w"])["qty"].sum()
    rows = []
    for uid in sorted(set(fc["unique_id"]) | set(on_hand)):
        oh = float(on_hand.get(uid, 0.0))
        for w in range(weeks):
            d = float(dem.get((uid, w), 0.0))
            q = float(rec.get((uid, w), 0.0)) if len(rec) else 0.0
            avail = oh + q
            served = min(avail, d)
            rows.append({"unique_id": uid, "week": w, "start": start + timedelta(weeks=w), "demand": d, "receipts": q,
                         "served": served, "short": d - served, "end_on_hand": avail - served})
            oh = avail - served
    return pd.DataFrame(rows)


def apply_disruption(ev: Disruption, fc: pd.DataFrame, on_hand: dict[str, float], receipts: pd.DataFrame, start: date) -> tuple[pd.DataFrame, dict[str, float], pd.DataFrame, pd.Series]:
    """Return disrupted (fc, on_hand, receipts) and a boolean mask of affected receipt rows."""
    fc2, oh2, rc2 = fc.copy(), dict(on_hand), receipts.copy()
    hit = pd.Series(False, index=rc2.index)
    s, e = ev.start or start, ev.end or (start + timedelta(weeks=52))
    item_ok = (lambda it: ev.items is None or it in ev.items)  # noqa: E731
    loc_ok = (lambda uid: ev.locations is None or _parts(uid)[1] in ev.locations)  # noqa: E731
    if len(rc2):
        exp = pd.to_datetime(rc2["expected"]).dt.date
        sel = rc2["item"].map(item_ok) & rc2["unique_id"].map(loc_ok)
        if ev.partner:
            sel &= rc2["partner"] == ev.partner
        if ev.type in ("supplier_delay", "lane_delay"):
            hit = sel
            rc2.loc[hit, "expected"] = [d + timedelta(days=ev.delay_days) for d in exp[hit]]
        elif ev.type == "supplier_outage":
            hit = sel & exp.between(s, e)
            rc2.loc[hit, "expected"] = e + timedelta(days=max(ev.delay_days, 7))
        elif ev.type == "capacity_cut":
            hit = sel & exp.between(s, e)
            rc2.loc[hit, "qty"] = rc2.loc[hit, "qty"] * (1 - ev.pct)
    if ev.type == "demand_surge":
        ds = pd.to_datetime(fc2["ds"]).dt.date
        sel = fc2["unique_id"].map(lambda u: item_ok(_parts(u)[0]) and loc_ok(u)) & ds.between(s, e)
        fc2.loc[sel, "yhat"] = fc2.loc[sel, "yhat"] * (1 + ev.pct)
    if ev.type == "quality_hold":
        for uid in list(oh2):
            if item_ok(_parts(uid)[0]) and loc_ok(uid):
                oh2[uid] = oh2[uid] * (1 - ev.pct)
    return fc2, oh2, rc2, hit


def assess(ev: Disruption, fc: pd.DataFrame, on_hand: dict[str, float], store: DocumentStore, registry: PartnerRegistry, *,
           start: date, price: dict[str, float] | None = None, safety_stock: dict[str, float] | None = None,
           cfg: MitigationConfig | None = None) -> dict[str, Any]:
    cfg = cfg or MitigationConfig()
    price = price or {}
    safety_stock = safety_stock or {}
    weeks = cfg.horizon_weeks
    supply = open_supply(store)
    rc = _receipts_by_uid(supply, fc)
    base = project(fc, on_hand, rc, start, weeks)
    fc2, oh2, rc2, hit = apply_disruption(ev, fc, on_hand, rc, start)
    dis = project(fc2, oh2, rc2, start, weeks)
    b = base.groupby("unique_id").agg(base_short=("short", "sum"), base_demand=("demand", "sum"))
    d = dis.groupby("unique_id").agg(short=("short", "sum"), demand=("demand", "sum"))
    first = lambda p: p[p["short"] > 1e-6].groupby("unique_id")["start"].min()  # noqa: E731
    imp = b.join(d).fillna(0.0)
    imp["first_stockout_base"] = first(base)
    imp["first_stockout"] = first(dis)
    imp["extra_short"] = (imp["short"] - imp["base_short"]).clip(lower=0)
    imp = imp.reset_index()
    imp["item"] = imp["unique_id"].map(lambda u: _parts(u)[0])
    imp["price"] = imp["item"].map(lambda it: price.get(it, cfg.default_price))
    imp["revenue_at_risk"] = (imp["extra_short"] * imp["price"]).round(2)
    impacted = imp[imp["extra_short"] > 0.5].sort_values("revenue_at_risk", ascending=False)

    # ---- mitigation options per impacted series ----------------------------------------------------------------
    end_oh = dis.pivot(index="unique_id", columns="week", values="end_on_hand")
    donors_left: dict[str, float] = {}
    for uid in end_oh.index:
        donors_left[uid] = max(0.0, float(end_oh.loc[uid].min()) - safety_stock.get(uid, 0.0))
    options, plan = [], []
    for r in impacted.itertuples(index=False):
        need = float(r.extra_short)
        short_by_week = dis[dis["unique_id"] == r.unique_id].set_index("week")["short"]
        def recoverable(from_day: int) -> float:
            w0 = int(np.ceil(from_day / 7))
            return float(short_by_week[short_by_week.index >= w0].sum())
        opts = []
        # 1) rebalance from other locations of the same item
        for donor, surplus in sorted(donors_left.items(), key=lambda kv: -kv[1]):
            if donor == r.unique_id or _parts(donor)[0] != r.item or surplus < 1:
                continue
            q = min(surplus, need, recoverable(cfg.transfer_days))
            if q >= 1:
                opts.append({"unique_id": r.unique_id, "action": "rebalance", "from": donor, "qty": round(q, 1),
                             "arrives": str(start + timedelta(days=cfg.transfer_days)), "cost": round(q * cfg.transfer_cost_per_unit, 2),
                             "recovers_units": round(q, 1), "explain": f"transfer {q:.0f} surplus units from {donor}"})
        # 2) alternate supplier
        base_price = next((t.unit_price for _, t in registry.suppliers_for(r.item)), None)
        for p, t in registry.suppliers_for(r.item):
            if ev.partner and p.id == ev.partner:
                continue
            q = min(need, recoverable(int(t.lead_time_days)))
            cap = t.capacity_per_week * max(1, weeks - int(t.lead_time_days // 7)) if t.capacity_per_week else None
            if cap is not None:
                q = min(q, cap)
            if q >= 1:
                prem = max(0.0, t.unit_price - (base_price or t.unit_price))
                opts.append({"unique_id": r.unique_id, "action": "alternate_supplier", "from": p.id, "qty": round(max(q, t.moq), 1),
                             "arrives": str(start + timedelta(days=int(t.lead_time_days))), "cost": round(q * prem, 2),
                             "recovers_units": round(q, 1), "explain": f"order {max(q, t.moq):.0f} from {p.name} (lead time {t.lead_time_days:.0f}d, "
                                                                        f"price {t.unit_price:.2f})"})
        # 3) expedite delayed open orders
        if ev.type in ("supplier_delay", "lane_delay", "supplier_outage") and len(rc2):
            mine = rc2[hit & (rc2["unique_id"] == r.unique_id)]
            if len(mine):
                val = float((mine["qty"] * price.get(r.item, cfg.default_price)).sum())
                q = min(need, need * cfg.expedite_recovery_pct)
                opts.append({"unique_id": r.unique_id, "action": "expedite", "from": ",".join(sorted(set(mine["po"]))), "qty": round(float(mine["qty"].sum()), 1),
                             "arrives": "earlier by ~" + str(int(ev.delay_days * cfg.expedite_recovery_pct)) + "d", "cost": round(val * cfg.expedite_cost_pct, 2),
                             "recovers_units": round(q, 1), "explain": f"expedite open POs {sorted(set(mine['po']))}"})
        for o in opts:
            o["cost_per_unit_recovered"] = round(o["cost"] / o["recovers_units"], 3) if o["recovers_units"] else None
        options.extend(opts)
        remaining = need
        for o in sorted(opts, key=lambda o: (o["cost_per_unit_recovered"] or 0.0, o["action"] != "rebalance")):
            if remaining < 1:
                break
            take = min(o["recovers_units"], remaining)
            if o["action"] == "rebalance":
                if donors_left.get(o["from"], 0) < 1:
                    continue
                take = min(take, donors_left[o["from"]])
                donors_left[o["from"]] -= take
            frac = take / o["recovers_units"] if o["recovers_units"] else 0
            plan.append({**o, "recovers_units": round(take, 1), "cost": round(o["cost"] * frac, 2)})
            remaining -= take
        if remaining >= 1:
            plan.append({"unique_id": r.unique_id, "action": "allocate", "from": None, "qty": round(remaining, 1), "arrives": None, "cost": 0.0,
                         "recovers_units": 0.0, "explain": f"{remaining:.0f} units remain short: allocate to priority customers"})
    plan_df = pd.DataFrame(plan)
    recovered = float(plan_df["recovers_units"].sum()) if len(plan_df) else 0.0
    extra = float(impacted["extra_short"].sum())
    return {
        "impact": imp, "impacted": impacted, "options": pd.DataFrame(options), "plan": plan_df, "baseline": base, "disrupted": dis,
        "summary": {
            "disruption": ev.model_dump(mode="json"), "meaning": DISRUPTION_TYPES[ev.type],
            "open_supply_lines_affected": int(hit.sum()) if len(hit) else 0,
            "series_impacted": int(len(impacted)), "extra_short_units": round(extra, 1),
            "revenue_at_risk": round(float(impacted["revenue_at_risk"].sum()), 2),
            "plan_recovers_units": round(recovered, 1), "plan_recovery_pct": round(recovered / extra, 3) if extra else None,
            "plan_cost": round(float(plan_df["cost"].sum()), 2) if len(plan_df) else 0.0,
            "residual_short_units": round(max(0.0, extra - recovered), 1),
            "actions": plan_df["action"].value_counts().to_dict() if len(plan_df) else {},
        },
    }
