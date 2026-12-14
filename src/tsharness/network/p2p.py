"""Procure-to-pay: draft POs from the inventory policy, validate POs (contract, MOQ/pack, price, demand-plan
sanity, lead-time feasibility, duplicates, budget, approval limits) and 3-way match invoices against PO, ASN and
goods receipt. Unlike a pure transaction network, PO checks are grounded in the *forecast and inventory policy*:
an order that the plan does not support is flagged before it is sent."""

from __future__ import annotations

import math
from collections import defaultdict
from datetime import date, timedelta
from typing import Any

import pandas as pd
from pydantic import BaseModel

from tsharness.network.objects import DocType, Document, Line, is_issued
from tsharness.network.registry import DocumentStore, PartnerRegistry

PO_CHECKS = {
    "partner_unknown": "The supplier is not in the partner registry.",
    "partner_inactive": "The supplier is suspended or still onboarding.",
    "no_contract": "No contract term (price, MOQ, lead time) exists for this item with this supplier.",
    "price_variance": "Unit price differs from the contract price by more than the partner's tolerance.",
    "below_moq": "Ordered quantity is below the supplier's minimum order quantity.",
    "pack_multiple": "Ordered quantity is not a multiple of the case pack.",
    "overbuy_vs_plan": "Ordered quantity is well above what the inventory policy recommends.",
    "underbuy_vs_plan": "Ordered quantity is well below what the inventory policy recommends (stockout risk).",
    "excess_cover": "After this order the item would hold more weeks of forecast demand than the excess limit.",
    "lead_time_infeasible": "Requested delivery date is earlier than the contracted lead time allows.",
    "duplicate_po": "Another open PO for the same supplier and item was issued recently.",
    "over_budget": "PO value exceeds the remaining budget.",
    "needs_approval": "PO value is above the auto-approval limit; a person must approve it.",
    "capacity_exceeded": "Ordered quantity exceeds the supplier's weekly capacity in the contract.",
}

MATCH_CHECKS = {
    "price_mismatch": "Invoiced unit price differs from the PO price beyond tolerance.",
    "over_invoiced": "Invoiced quantity exceeds the quantity received.",
    "not_received": "Invoice bills for goods with no goods receipt yet.",
    "short_shipment": "Received less than the supplier confirmed (or ordered, if unconfirmed) beyond tolerance.",
    "asn_receipt_mismatch": "Quantity on the ship notice differs from what was physically received.",
    "item_not_on_po": "Invoice line is for an item that is not on the PO.",
    "duplicate_invoice": "Same invoice number (or same PO and amount) was already invoiced.",
    "po_not_found": "Invoice references a PO we do not have.",
}


class P2PConfig(BaseModel):
    auto_approve_limit: float = 25000.0
    overbuy_ratio: float = 1.5
    underbuy_ratio: float = 0.5
    excess_cover_periods: float = 26.0
    duplicate_window_days: int = 7
    budget: float | None = None
    buyer_id: str = "BUYER"


def _parts(uid: str) -> tuple[str, str | None]:
    p = str(uid).split("/")
    return p[-1], (p[-2] if len(p) > 1 else None)


def draft_purchase_orders(policy: pd.DataFrame, registry: PartnerRegistry, *, today: date | None = None,
                          buyer: str = "BUYER", item_col: str | None = None, start_no: int = 1,
                          open_qty: dict[tuple[str, str | None], float] | None = None) -> tuple[list[Document], list[dict[str, Any]]]:
    """Group the policy's recommended orders by preferred supplier into draft POs (one PO per supplier+location).

    ``open_qty`` (item, location) → quantity already on open POs: netted from the order-up-to gap so supply that
    is already in flight is not ordered twice."""
    today = today or date.today()
    open_qty = open_qty or {}
    groups: dict[tuple[str, str | None], list[Line]] = defaultdict(list)
    lead: dict[tuple[str, str | None], float] = {}
    unsourced: list[dict[str, Any]] = []
    netted: list[dict[str, Any]] = []
    for r in policy.itertuples(index=False):
        item, loc = (getattr(r, item_col), None) if item_col else _parts(r.unique_id)
        need = float(r.recommended_order)
        inflight = open_qty.get((item, loc), 0.0)
        if inflight and hasattr(r, "order_up_to") and hasattr(r, "inventory_position"):
            gap = float(r.order_up_to) - float(r.inventory_position) - inflight
            need_net = max(0.0, gap) if float(r.inventory_position) + inflight <= float(r.reorder_point) else 0.0
            if need_net < need:
                netted.append({"unique_id": r.unique_id, "recommended": round(need, 1), "open_po_qty": round(inflight, 1), "net": round(need_net, 1)})
            need = need_net
        if need <= 0:
            continue
        cands = registry.suppliers_for(item)
        if not cands:
            unsourced.append({"unique_id": r.unique_id, "item": item, "qty": need, "reason": "no supplier contract"})
            continue
        p, t = cands[0]
        qty = need
        qty = max(qty, t.moq)
        qty = math.ceil(qty / t.pack_size) * t.pack_size if t.pack_size > 1 else math.ceil(qty)
        key = (p.id, loc)
        groups[key].append(Line(line_no=str(len(groups[key]) + 1), item=item, gtin=t.gtin, vendor_item=t.vendor_item, qty=qty,
                                unit_price=t.unit_price, location=loc))
        lead[key] = max(lead.get(key, 0.0), t.lead_time_days)
    docs = []
    for i, ((pid, loc), lines) in enumerate(sorted(groups.items(), key=lambda kv: (kv[0][0], kv[0][1] or ""))):
        docs.append(Document(doc_type=DocType.PURCHASE_ORDER, number=f"PO{today:%y%m%d}{start_no + i:03d}", sender=buyer, receiver=pid,
                             issue_date=today, requested_date=today + timedelta(days=int(math.ceil(lead[(pid, loc)]))),
                             status="draft", lines=lines, source_format="planned",
                             extra={"location": loc, "origin": "inventory_policy", "netted_open_supply": bool(open_qty)}))
    if netted:
        unsourced.extend({"unique_id": n["unique_id"], "item": _parts(n["unique_id"])[0], "qty": n["net"], "reason":
                          f"netted {n['open_po_qty']} units already on open POs (policy recommended {n['recommended']})"} for n in netted)
    return docs, unsourced


def validate_po(po: Document, registry: PartnerRegistry, store: DocumentStore | None = None, *,
                policy: pd.DataFrame | None = None, forecast_weekly: pd.DataFrame | None = None, cfg: P2PConfig | None = None,
                budget_used: float = 0.0) -> dict[str, Any]:
    """Return {decision: approve|needs_review|reject, findings: [...]} for one PO."""
    cfg = cfg or P2PConfig()
    f: list[dict[str, Any]] = []

    def add(code: str, sev: str, line: str | None = None, **ev: Any) -> None:
        f.append({"code": code, "severity": sev, "line": line, "message": PO_CHECKS[code], "evidence": ev})

    p = registry.get(po.receiver)
    if p is None:
        add("partner_unknown", "error", supplier=po.receiver)
    elif p.status != "active":
        add("partner_inactive", "error", supplier=p.id, status=p.status)
    loc = po.extra.get("location")
    pol_idx: dict[tuple[str, str | None], Any] = {}
    if policy is not None and len(policy):
        for r in policy.itertuples(index=False):
            pol_idx[_parts(r.unique_id)] = r
            pol_idx.setdefault((_parts(r.unique_id)[0], None), r)
    fc_idx: dict[tuple[str, str | None], float] = {}
    if forecast_weekly is not None and len(forecast_weekly):
        mean = forecast_weekly.groupby("unique_id")["yhat"].mean()
        for uid, v in mean.items():
            it, lc = _parts(str(uid))
            fc_idx[(it, lc)] = float(v)
            fc_idx[(it, None)] = fc_idx.get((it, None), 0.0) + float(v)
    for ln in po.lines:
        t = p.term_for(ln.item, ln.gtin) if p else None
        if p is not None and t is None:
            add("no_contract", "error", ln.line_no, item=ln.item)
        if t is not None:
            if ln.unit_price is not None and t.unit_price > 0:
                var = (ln.unit_price - t.unit_price) / t.unit_price * 100
                if abs(var) > p.price_tolerance_pct:  # type: ignore[union-attr]
                    add("price_variance", "warning", ln.line_no, po_price=ln.unit_price, contract_price=t.unit_price, variance_pct=round(var, 2))
            if t.moq and ln.qty < t.moq:
                add("below_moq", "error", ln.line_no, qty=ln.qty, moq=t.moq)
            if t.pack_size > 1 and abs(ln.qty / t.pack_size - round(ln.qty / t.pack_size)) > 1e-9:
                add("pack_multiple", "warning", ln.line_no, qty=ln.qty, pack_size=t.pack_size)
            if po.requested_date and po.issue_date and (po.requested_date - po.issue_date).days < t.lead_time_days:
                add("lead_time_infeasible", "warning", ln.line_no, requested_days=(po.requested_date - po.issue_date).days,
                    contract_lead_time_days=t.lead_time_days)
            if t.capacity_per_week and ln.qty > t.capacity_per_week * max(1.0, t.lead_time_days / 7):
                add("capacity_exceeded", "warning", ln.line_no, qty=ln.qty, capacity_per_week=t.capacity_per_week)
        key = (ln.item or "", ln.location or loc)
        r = pol_idx.get(key) or pol_idx.get((ln.item or "", None))
        if r is not None:
            rec = float(r.recommended_order)
            if rec > 0 and ln.qty > cfg.overbuy_ratio * rec + (t.pack_size if t else 0) + (t.moq if t else 0):
                add("overbuy_vs_plan", "warning", ln.line_no, qty=ln.qty, recommended=round(rec, 1))
            elif rec > 0 and ln.qty < cfg.underbuy_ratio * rec:
                add("underbuy_vs_plan", "warning", ln.line_no, qty=ln.qty, recommended=round(rec, 1))
            elif rec == 0 and ln.qty > 0 and str(r.status) in ("ok", "overstock"):
                add("overbuy_vs_plan", "warning", ln.line_no, qty=ln.qty, recommended=0.0, plan_status=str(r.status))
        wk = fc_idx.get(key) or fc_idx.get((ln.item or "", None))
        if wk and wk > 0:
            onhand = float(getattr(r, "on_hand", 0.0) or 0.0) if r is not None else 0.0
            cover = (onhand + ln.qty) / wk
            if cover > cfg.excess_cover_periods:
                add("excess_cover", "warning", ln.line_no, weeks_of_cover_after=round(cover, 1), limit=cfg.excess_cover_periods)
        if store is not None and ln.item:
            since = (po.issue_date or date.today()) - timedelta(days=cfg.duplicate_window_days)
            for other in store.find(DocType.PURCHASE_ORDER, partner=po.receiver):
                if other.number == po.number or other.status in ("cancelled", "closed", "rejected"):
                    continue
                if po.extra.get("netted_open_supply") and is_issued(other):
                    continue  # already counted as open supply when this draft was sized
                my_loc = ln.location or loc
                same = [o for o in other.lines if o.item == ln.item and (o.location or other.extra.get("location")) == my_loc]
                if other.issue_date and other.issue_date >= since and same:
                    add("duplicate_po", "warning", ln.line_no, other_po=other.number, other_date=str(other.issue_date))
                    break
    if cfg.budget is not None and budget_used + po.value > cfg.budget:
        add("over_budget", "error", value=round(po.value, 2), budget_remaining=round(cfg.budget - budget_used, 2))
    if po.value > cfg.auto_approve_limit:
        add("needs_approval", "info", value=round(po.value, 2), limit=cfg.auto_approve_limit)
    errors = [x for x in f if x["severity"] == "error"]
    warns = [x for x in f if x["severity"] in ("warning", "info")]
    decision = "reject" if errors else ("needs_review" if warns else "approve")
    return {"po": po.number, "supplier": po.receiver, "value": round(po.value, 2), "lines": len(po.lines), "decision": decision,
            "findings": f}


def three_way_match(store: DocumentStore, registry: PartnerRegistry, invoice: Document) -> dict[str, Any]:
    """Match one invoice against its PO, ASNs and goods receipts (line by item). Decision: pay | hold."""
    f: list[dict[str, Any]] = []

    def add(code: str, sev: str, item: str | None = None, **ev: Any) -> None:
        f.append({"code": code, "severity": sev, "item": item, "message": MATCH_CHECKS[code], "evidence": ev})

    po_no = invoice.ref_po or next((ln.ref_po for ln in invoice.lines if ln.ref_po), None)
    pos = [d for d in store.find(DocType.PURCHASE_ORDER, number=po_no)] if po_no else []
    partner = registry.get(invoice.sender)
    ptol = (partner.price_tolerance_pct if partner else 2.0) / 100
    qtol = (partner.qty_tolerance_pct if partner else 2.0) / 100
    for other in store.find(DocType.INVOICE, partner=invoice.sender):
        if other.doc_id == invoice.doc_id:
            continue
        same_no = other.number == invoice.number
        same_amt = other.ref_po == invoice.ref_po and abs(other.value - invoice.value) < 0.01 and other.received_at < invoice.received_at
        if same_no or same_amt:
            add("duplicate_invoice", "error", other_invoice=other.number, amount=round(other.value, 2))
            break
    if not pos:
        add("po_not_found", "error", ref_po=po_no)
        return _match_result(invoice, f, po_no, at_risk=invoice.value)
    po = pos[-1]
    asn_lines = [ln for d in store.find(DocType.ASN, ref_po=po.number) for ln in d.lines if (ln.ref_po or d.ref_po) == po.number]
    rec_lines = [ln for d in store.find(DocType.RECEIPT, ref_po=po.number) for ln in d.lines if (ln.ref_po or d.ref_po) == po.number]
    ordered, shipped, received, invoiced = _sum(po.lines), _sum(asn_lines), _sum(rec_lines), _sum(invoice.lines)
    acks = store.find(DocType.PO_ACK, ref_po=po.number)
    confirmed = dict(ordered)
    if acks:  # the supplier's latest acknowledgement is the agreed quantity (rejected lines confirm 0)
        for ln in acks[-1].lines:
            if ln.item in confirmed:
                confirmed[ln.item] = 0.0 if ln.status == "rejected" else ln.qty
    po_price = {ln.item: ln.unit_price for ln in po.lines}
    at_risk = 0.0
    for ln in invoice.lines:
        it = ln.item
        if it not in ordered:
            add("item_not_on_po", "error", it, invoiced_qty=ln.qty)
            at_risk += ln.amount
            continue
        pp = po_price.get(it)
        if pp and ln.unit_price is not None and abs(ln.unit_price - pp) / pp > ptol:
            add("price_mismatch", "error", it, po_price=pp, invoice_price=ln.unit_price, overbilled=round((ln.unit_price - pp) * ln.qty, 2))
            at_risk += max(0.0, (ln.unit_price - pp) * ln.qty)
    for it, inv_q in invoiced.items():
        if it not in ordered:
            continue
        rec_q, ord_q, shp_q = received.get(it, 0.0), ordered[it], shipped.get(it)
        if rec_q == 0:
            add("not_received", "error", it, invoiced_qty=inv_q)
            at_risk += inv_q * (po_price.get(it) or 0)
        elif inv_q > rec_q * (1 + qtol):
            add("over_invoiced", "error", it, invoiced_qty=inv_q, received_qty=rec_q)
            at_risk += (inv_q - rec_q) * (po_price.get(it) or 0)
        conf_q = confirmed.get(it, ord_q)
        if rec_q and rec_q < conf_q * (1 - qtol):
            add("short_shipment", "warning", it, ordered_qty=ord_q, confirmed_qty=conf_q, received_qty=rec_q)
        if shp_q is not None and rec_q and abs(shp_q - rec_q) > max(1.0, shp_q * qtol):
            add("asn_receipt_mismatch", "warning", it, asn_qty=shp_q, received_qty=rec_q)
    return _match_result(invoice, f, po.number, at_risk=at_risk)


def _sum(lines: list[Line]) -> dict[str, float]:
    out: dict[str, float] = defaultdict(float)
    for ln in lines:
        out[ln.item or ln.gtin or "?"] += ln.qty
    return dict(out)


def _match_result(inv: Document, findings: list[dict[str, Any]], po: str | None, at_risk: float) -> dict[str, Any]:
    errors = {x["code"] for x in findings if x["severity"] == "error"}
    # an invoice that only lacks a goods receipt is normal (it often arrives first): wait, re-match on receipt
    decision = "awaiting_receipt" if errors == {"not_received"} else ("hold" if errors else "pay")
    return {"invoice": inv.number, "doc_id": inv.doc_id, "supplier": inv.sender, "po": po, "amount": round(inv.value, 2),
            "decision": decision, "amount_at_risk": round(at_risk if decision == "hold" else 0.0, 2), "findings": findings}


def receipts_from_frame(df: pd.DataFrame, buyer: str = "BUYER") -> list[Document]:
    """Goods receipts from a WMS/ERP extract with columns receipt_no, po, supplier, date, item, qty[, lot, location]."""
    cols = {c.lower(): c for c in df.columns}
    need = ["receipt_no", "po", "supplier", "date", "item", "qty"]
    miss = [c for c in need if c not in cols]
    if miss:
        raise ValueError(f"receipts need columns {need}; missing {miss}")
    out = []
    for (no, po, sup), g in df.groupby([cols["receipt_no"], cols["po"], cols["supplier"]], sort=False):
        lines = [Line(line_no=str(i + 1), item=str(r[cols["item"]]), qty=float(r[cols["qty"]]), ref_po=str(po),
                      lot=str(r[cols["lot"]]) if "lot" in cols and pd.notna(r[cols["lot"]]) else None,
                      location=str(r[cols["location"]]) if "location" in cols and pd.notna(r[cols["location"]]) else None)
                 for i, (_, r) in enumerate(g.iterrows())]
        d0 = pd.to_datetime(g[cols["date"]]).min().date()
        out.append(Document(doc_type=DocType.RECEIPT, number=str(no), sender=str(sup), receiver=buyer, ref_po=str(po),
                            issue_date=d0, delivery_date=d0, lines=lines, source_format="csv"))
    return out
