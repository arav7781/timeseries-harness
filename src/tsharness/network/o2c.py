"""Order-to-cash: time-phased available-to-promise (ATP) and order promising.

ATP per item uses *cumulative ATP with look-ahead*: ATP available in bucket t is
``min_{s >= t} (cumulative supply_s - cumulative commitments_s)``, so promising stock today can never make a
later, already-confirmed commitment short. Orders are promised in priority / FIFO order (or fair-share when an
allocation is constrained): full on the requested date, else partial now + the remainder on the earliest date
that ATP allows, else backorder. Optionally a share of forecast demand is reserved for unplanned orders.
"""

from __future__ import annotations

from datetime import date, timedelta
from typing import Any, Literal

import numpy as np
import pandas as pd

from tsharness.network.objects import Document, Line

PROMISE_STATUS = {
    "confirmed": "Promised in full on the requested date.",
    "confirmed_late": "Promised in full, but later than requested (earliest date ATP allows).",
    "partial": "Part promised on the requested date, the rest on a later date.",
    "backorder": "Nothing can be promised within the horizon; waits for new supply.",
    "rejected": "Unknown item or invalid quantity.",
}


def _bucket(d: date, start: date, days: int) -> int:
    return max(0, (d - start).days // days)


def atp_table(on_hand: dict[str, float], receipts: pd.DataFrame | None, commitments: pd.DataFrame | None, *, start: date,
              buckets: int = 12, bucket_days: int = 7, reserve: pd.DataFrame | None = None) -> pd.DataFrame:
    """receipts/commitments/reserve: columns item, date, qty. Returns item × bucket supply, demand and ATP."""
    items = sorted(set(on_hand) | set(receipts["item"] if receipts is not None and len(receipts) else []))
    rows = []
    for it in items:
        sup = np.zeros(buckets)
        dem = np.zeros(buckets)
        sup[0] += on_hand.get(it, 0.0)
        for frame, arr in ((receipts, sup), (commitments, dem), (reserve, dem)):
            if frame is None or not len(frame):
                continue
            sub = frame[frame["item"] == it]
            for d, q in zip(pd.to_datetime(sub["date"]).dt.date, sub["qty"]):
                b = _bucket(d, start, bucket_days)
                if b < buckets:
                    arr[b] += float(q)
        cum = np.cumsum(sup) - np.cumsum(dem)
        atp_cum = np.minimum.accumulate(cum[::-1])[::-1]
        for b in range(buckets):
            rows.append({"item": it, "bucket": b, "start": start + timedelta(days=b * bucket_days), "supply": sup[b], "committed": dem[b],
                         "projected_available": cum[b], "atp_cumulative": max(0.0, atp_cum[b])})
    return pd.DataFrame(rows)


def promise_orders(orders: list[Document], atp: pd.DataFrame, *, start: date, bucket_days: int = 7,
                   rule: Literal["priority", "fifo", "fair_share"] = "priority", priority: dict[str, int] | None = None,
                   allow_partial: bool = True) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Promise customer order lines against ATP. Returns (promises, updated ATP)."""
    priority = priority or {}
    atp = atp.copy()
    buckets = int(atp["bucket"].max()) + 1 if len(atp) else 0
    cum: dict[str, np.ndarray] = {it: g.sort_values("bucket")["atp_cumulative"].to_numpy().astype(float) for it, g in atp.groupby("item")}
    lines = []
    for o in orders:
        for ln in o.lines:
            lines.append({"order": o.number, "customer": o.sender, "line_no": ln.line_no, "item": ln.item, "qty": float(ln.qty),
                          "requested": ln.promised_date or o.requested_date or start, "priority": priority.get(o.sender, 5),
                          "received": o.issue_date or start})
    if not lines:
        return pd.DataFrame(), atp
    df = pd.DataFrame(lines)
    order_by = ["priority", "received"] if rule == "priority" else ["received"]
    df = df.sort_values(order_by, kind="stable").reset_index(drop=True)
    if rule == "fair_share":
        # within each (item, requested bucket), scale requests to what is available, then promise the rest later
        df["bucket"] = [_bucket(d, start, bucket_days) for d in df["requested"]]
        scaled = []
        for (it, b), g in df.groupby(["item", "bucket"], sort=False):
            avail = cum[it][min(b, buckets - 1)] if it in cum else 0.0
            ratio = min(1.0, avail / g["qty"].sum()) if g["qty"].sum() > 0 else 1.0
            scaled.extend((idx, ratio) for idx in g.index)
        df["fair_ratio"] = pd.Series(dict(scaled))
    out = []

    def take(it: str, b: int, q: float) -> None:
        # consuming q at bucket b: later buckets lose q; earlier ones are capped by what remains at b
        arr = cum[it]
        cap = arr[b] - q
        arr[:b] = np.minimum(arr[:b], cap)
        arr[b:] -= q
        np.maximum(arr, 0, out=arr)

    for r in df.itertuples(index=False):
        it, q = r.item, r.qty
        if it not in cum or q <= 0:
            out.append({**r._asdict(), "promised_qty": 0.0, "promised_date": None, "status": "rejected", "remaining_date": None,
                        "remaining_qty": 0.0, "backorder_qty": 0.0})
            continue
        b = min(_bucket(r.requested, start, bucket_days), buckets - 1)
        avail = cum[it][b]
        first_q = min(q, avail) if allow_partial else (q if avail >= q else 0.0)
        if rule == "fair_share":
            first_q = min(first_q, q * float(getattr(r, "fair_ratio", 1.0)))
        if first_q > 0:
            take(it, b, first_q)
        rest = q - first_q
        later_b, later_q = None, 0.0
        if rest > 1e-9:
            for b2 in range(b + 1, buckets):
                if cum[it][b2] >= rest:
                    later_b, later_q = b2, rest
                    take(it, b2, rest)
                    break
            if later_b is None and allow_partial and b + 1 < buckets and cum[it][-1] > 1e-9:
                arr = cum[it]
                b2 = int(np.argmax(arr[b + 1:] >= arr[-1] - 1e-9)) + b + 1   # earliest bucket reaching the final ATP
                later_b, later_q = b2, float(min(rest, arr[b2]))
                take(it, b2, later_q)
        if rest <= 1e-9:
            status, pdate = "confirmed", r.requested
        elif first_q > 0 and later_b is not None:
            status, pdate = "partial", r.requested
        elif first_q == 0 and later_b is not None:
            status, pdate = "confirmed_late", start + timedelta(days=later_b * bucket_days)
            first_q, later_q, later_b = later_q, 0.0, None
        elif first_q > 0:
            status, pdate = "partial", r.requested
        else:
            status, pdate = "backorder", None
        out.append({**r._asdict(), "promised_qty": round(first_q, 3), "promised_date": pdate, "status": status,
                    "remaining_qty": round(later_q, 3), "remaining_date": start + timedelta(days=later_b * bucket_days) if later_b is not None else None,
                    "backorder_qty": round(max(0.0, q - first_q - later_q), 3)})
    res = pd.DataFrame(out).drop(columns=[c for c in ("bucket", "fair_ratio") if c in out[0]], errors="ignore")
    for it, arr in cum.items():
        atp.loc[atp["item"] == it, "atp_after_promising"] = arr
    return res, atp


def acknowledgements(orders: list[Document], promises: pd.DataFrame, seller: str, issue_date: date | None = None) -> list[Document]:
    """Seller-side 855/ORDRSP documents for the promised customer orders."""
    from tsharness.network.objects import DocType

    acks = []
    for o in orders:
        p = promises[promises["order"] == o.number]
        lines = []
        for ln in o.lines:
            r = p[p["line_no"] == ln.line_no]
            if r.empty:
                continue
            r0 = r.iloc[0]
            st = {"confirmed": "accepted", "confirmed_late": "changed", "partial": "changed", "backorder": "backordered",
                  "rejected": "rejected"}[r0["status"]]
            lines.append(Line(line_no=ln.line_no, item=ln.item, gtin=ln.gtin, qty=float(r0["promised_qty"] + r0["remaining_qty"]),
                              unit_price=ln.unit_price, status=st,
                              promised_date=r0["remaining_date"] if r0["remaining_qty"] > 0 else r0["promised_date"], ref_po=o.number))
        acks.append(Document(doc_type=DocType.PO_ACK, number=f"SO-{o.number}", ref_po=o.number, sender=seller, receiver=o.sender,
                             issue_date=issue_date or date.today(), lines=lines, source_format="generated"))
    return acks


def summarize_promises(promises: pd.DataFrame) -> dict[str, Any]:
    if promises.empty:
        return {"lines": 0}
    q = promises["qty"].sum()
    on_req = promises.loc[promises["status"].isin(["confirmed", "partial"]), "promised_qty"].sum()
    return {"lines": int(len(promises)), "status_counts": promises["status"].value_counts().to_dict(),
            "requested_units": round(float(q), 1), "promised_on_requested_date_units": round(float(on_req), 1),
            "fill_rate_on_request": round(float(on_req / q), 4) if q else None,
            "backorder_units": round(float(promises["backorder_qty"].sum()), 1)}
