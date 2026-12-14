"""Partner scorecards from the document trail: acknowledgement rate/latency, on-time-in-full (OTIF), ASN accuracy,
invoice first-pass match, and *measured* lead times. The measured lead-time mean/std is fed back into inventory
planning (``lead_time_overrides``) so safety stock reflects how suppliers actually perform, not the contract."""

from __future__ import annotations

from typing import Any

import numpy as np
import pandas as pd

from tsharness.network.objects import DocType, is_issued
from tsharness.network.registry import DocumentStore, PartnerRegistry

METRIC_DESCRIPTIONS = {
    "ack_rate": "Share of POs the supplier acknowledged (855/ORDRSP).",
    "ack_latency_days": "Median days from PO issue to acknowledgement.",
    "ack_clean_rate": "Share of acknowledged lines accepted without quantity/date changes.",
    "on_time": "Share of PO lines received on or before the requested date (+ grace days).",
    "in_full": "Share of PO lines received in full (within quantity tolerance).",
    "otif": "On-time AND in-full share of PO lines — the headline supplier reliability metric.",
    "asn_accuracy": "Share of shipped lines where the ship notice quantity matched what was received.",
    "asn_before_receipt": "Share of receipts for which a ship notice arrived first (needed for dock planning).",
    "invoice_first_pass": "Share of invoices that passed 3-way match without a hold.",
    "lead_time_mean_days": "Measured PO-to-receipt lead time (mean).",
    "lead_time_std_days": "Measured lead-time variability (standard deviation) — drives safety stock.",
    "lead_time_vs_contract": "Measured mean minus contracted lead time (positive = slower than promised).",
    "score": "Composite 0-100: 40% OTIF, 15% ack rate, 15% ASN accuracy, 15% invoice first pass, 15% lead-time adherence.",
}


def receipt_facts(store: DocumentStore) -> pd.DataFrame:
    """One row per (PO, item): ordered/requested vs received qty/date, and ASN qty."""
    po = store.lines_frame(DocType.PURCHASE_ORDER)
    if po.empty:
        return pd.DataFrame()
    issued = {d.number for d in store.find(DocType.PURCHASE_ORDER) if is_issued(d)}
    po = po[po["ref_po"].isin(issued)]
    if po.empty:
        return pd.DataFrame()
    po = po.groupby(["ref_po", "receiver", "item"], as_index=False).agg(
        ordered=("qty", "sum"), issue_date=("issue_date", "min"), requested_date=("requested_date", "min"), price=("unit_price", "mean"))
    po = po.rename(columns={"receiver": "partner"})
    rc = store.lines_frame(DocType.RECEIPT)
    if not rc.empty:
        rc = rc.groupby(["ref_po", "item"], as_index=False).agg(received=("qty", "sum"), received_date=("delivery_date", "max"),
                                                                  receipt_logged=("received_at", "min"))
        po = po.merge(rc, on=["ref_po", "item"], how="left")
    else:
        po[["received", "received_date", "receipt_logged"]] = np.nan
    asn = store.lines_frame(DocType.ASN)
    if not asn.empty:
        asn = asn.groupby(["ref_po", "item"], as_index=False).agg(shipped=("qty", "sum"), ship_date=("ship_date", "min"),
                                                                   asn_logged=("received_at", "min"))
        po = po.merge(asn, on=["ref_po", "item"], how="left")
    else:
        po[["shipped", "ship_date", "asn_logged"]] = np.nan
    return po


def partner_scorecards(store: DocumentStore, registry: PartnerRegistry, matches: list[dict[str, Any]] | None = None) -> pd.DataFrame:
    facts = receipt_facts(store)
    acks = store.lines_frame(DocType.PO_ACK)
    pos = store.find(DocType.PURCHASE_ORDER)
    rows = []
    for p in registry.list():
        if not ({"supplier", "cmo", "manufacturer"} & set(p.roles)):
            continue
        my_pos = [d for d in pos if d.receiver == p.id and is_issued(d)]
        if not my_pos:
            rows.append({"partner": p.id, "name": p.name, "pos": 0})
            continue
        po_nos = {d.number for d in my_pos}
        issue = {d.number: d.issue_date for d in my_pos}
        a = acks[acks["ref_po"].isin(po_nos)] if not acks.empty else acks
        acked = set(a["ref_po"]) if not a.empty else set()
        lat = [(pd.Timestamp(g["issue_date"].min()) - pd.Timestamp(issue[po_])).days for po_, g in a.groupby("ref_po")] if not a.empty else []
        clean = float((a["line_status"] == "accepted").mean()) if not a.empty else np.nan
        f = facts[(facts["partner"] == p.id) & facts["ref_po"].isin(po_nos)] if not facts.empty else facts
        got = f[f["received"].notna()] if not f.empty else f
        grace = pd.Timedelta(days=p.otif_grace_days)
        if not got.empty:
            on_time = pd.to_datetime(got["received_date"]) <= pd.to_datetime(got["requested_date"]) + grace
            in_full = got["received"] >= got["ordered"] * (1 - p.qty_tolerance_pct / 100)
            lt = (pd.to_datetime(got["received_date"]) - pd.to_datetime(got["issue_date"])).dt.days.astype(float)
            sh = got[got["shipped"].notna()]
            asn_ok = (abs(sh["shipped"] - sh["received"]) <= np.maximum(1.0, sh["shipped"] * p.qty_tolerance_pct / 100)).mean() if len(sh) else np.nan
            asn_first = (pd.to_datetime(got["asn_logged"]) <= pd.to_datetime(got["receipt_logged"])).mean() if got["asn_logged"].notna().any() else np.nan
        else:
            on_time = in_full = pd.Series(dtype=bool)
            lt = pd.Series(dtype=float)
            asn_ok = asn_first = np.nan
        contract_lt = np.mean([t.lead_time_days for t in p.terms]) if p.terms else np.nan
        my_m = [m for m in (matches or []) if m.get("supplier") == p.id]
        first_pass = float(np.mean([m["decision"] == "pay" for m in my_m])) if my_m else np.nan
        otif = float((on_time & in_full).mean()) if len(on_time) else np.nan
        lt_mean = float(lt.mean()) if len(lt) else np.nan
        lt_adherence = float(np.clip(1 - max(0.0, lt_mean - contract_lt) / max(contract_lt, 1), 0, 1)) if not np.isnan(lt_mean) and not np.isnan(contract_lt) else np.nan
        parts = {"otif": (otif, 0.40), "ack": (len(acked) / len(po_nos), 0.15), "asn": (asn_ok, 0.15), "inv": (first_pass, 0.15), "lt": (lt_adherence, 0.15)}
        avail = {k: v for k, v in parts.items() if v[0] is not None and not (isinstance(v[0], float) and np.isnan(v[0]))}
        score = 100 * sum(v * w for v, w in avail.values()) / sum(w for _, w in avail.values()) if avail else np.nan
        rows.append({
            "partner": p.id, "name": p.name, "pos": len(po_nos), "po_lines": int(len(f)), "ack_rate": round(len(acked) / len(po_nos), 3),
            "ack_latency_days": float(np.median(lat)) if lat else np.nan, "ack_clean_rate": round(clean, 3) if not np.isnan(clean) else np.nan,
            "lines_received": int(len(got)), "on_time": round(float(on_time.mean()), 3) if len(on_time) else np.nan,
            "in_full": round(float(in_full.mean()), 3) if len(in_full) else np.nan, "otif": round(otif, 3) if not np.isnan(otif) else np.nan,
            "asn_accuracy": round(float(asn_ok), 3) if not np.isnan(asn_ok) else np.nan,
            "asn_before_receipt": round(float(asn_first), 3) if not np.isnan(asn_first) else np.nan,
            "invoice_first_pass": round(first_pass, 3) if not np.isnan(first_pass) else np.nan,
            "lead_time_mean_days": round(lt_mean, 2) if not np.isnan(lt_mean) else np.nan,
            "lead_time_std_days": round(float(lt.std(ddof=1)), 2) if len(lt) > 2 else np.nan,
            "contract_lead_time_days": contract_lt, "lead_time_vs_contract": round(lt_mean - contract_lt, 2) if not np.isnan(lt_mean) else np.nan,
            "score": round(score, 1) if not np.isnan(score) else np.nan,
        })
    out = pd.DataFrame(rows)
    if not out.empty and "score" in out:
        out["tier"] = pd.cut(out["score"], [-1, 70, 85, 101], labels=["C", "B", "A"]).astype(str).replace("nan", "")
    return out


def lead_time_overrides(store: DocumentStore, registry: PartnerRegistry, min_obs: int = 3) -> pd.DataFrame:
    """Measured lead time per item (weeks) for items with enough receipts: feeds compute_inventory_policy."""
    facts = receipt_facts(store)
    if facts.empty or "received" not in facts:
        return pd.DataFrame(columns=["item", "lead_time_weeks", "lead_time_std_weeks", "observations"])
    got = facts[facts["received"].notna()].copy()
    got["lt_days"] = (pd.to_datetime(got["received_date"]) - pd.to_datetime(got["issue_date"])).dt.days.astype(float)
    g = got.groupby("item")["lt_days"].agg(["mean", "std", "count"]).reset_index()
    g = g[g["count"] >= min_obs]
    return pd.DataFrame({"item": g["item"], "lead_time_weeks": (g["mean"] / 7).round(3), "lead_time_std_weeks": (g["std"].fillna(0) / 7).round(3),
                         "observations": g["count"].astype(int)})
