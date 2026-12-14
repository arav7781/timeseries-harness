"""Serialization / traceability verification over GS1 EPCIS events (DSCSA-style unit-level tracing).

Builds each serial's lifecycle (commissioned → packed into SSCCs → shipped → received → decommissioned) from the
event stream, expanding aggregations so a pallet-level shipping event covers its children, then reports
discrepancies with a recommended action. Suspect-product handling follows the usual quarantine → investigate →
clear or notify flow; under the US DSCSA, a trading partner that determines product is illegitimate must notify
FDA and affected partners within 24 hours (this module flags; people decide).
"""

from __future__ import annotations

from collections import defaultdict
from datetime import date, datetime
from typing import Any

import pandas as pd

from tsharness.network.gs1 import parse_epc
from tsharness.network.objects import DocType, EpcisEvent
from tsharness.network.registry import DocumentStore

SERIAL_CHECKS = {
    "invalid_identifier": ("high", "EPC fails GS1 check-digit/format validation.", "Quarantine; verify the product identifier with the manufacturer."),
    "not_commissioned": ("critical", "Serial was shipped or received but never commissioned by a manufacturer (possible counterfeit).",
                         "Quarantine as suspect product; request verification from the manufacturer; if illegitimate notify FDA and partners within 24h."),
    "duplicate_commissioning": ("critical", "Same serial commissioned more than once (possible cloned identifier).",
                                "Quarantine all units with this serial; investigate with the manufacturer."),
    "received_not_shipped": ("high", "We received a serial that no shipping event sent to us (overage or diverted product).",
                             "Hold the unit; ask the shipper for corrected shipping events / transaction information."),
    "shipped_not_received": ("medium", "A serial shipped to us has not been received after the grace period (shortage or diversion).",
                             "Open a shortage case with the shipper; check receiving scans."),
    "decommissioned_in_supply": ("critical", "Serial was decommissioned/dispensed/destroyed and then appears in supply again.",
                                 "Quarantine as suspect product; investigate re-entry into the supply chain."),
    "recalled": ("critical", "Serial or lot is on the recall / illegitimate list.", "Quarantine and return/destroy per recall instructions."),
    "expired": ("high", "Product shipped or received after its expiry date.", "Do not distribute; return or destroy."),
    "missing_transaction_info": ("medium", "Shipping event has no business transaction (PO/despatch advice) link.",
                                 "Ask the shipper for transaction information linking the shipment to the order."),
    "asn_epcis_mismatch": ("high", "Serial count per GTIN on EPCIS differs from the quantity on the ship notice for the same PO.",
                           "Reconcile the ship notice with the serialized shipment before receipt."),
    "aggregation_conflict": ("medium", "Unit is packed in two different parents at the same time.", "Correct aggregation data with the packer."),
}

_DECOM = {"decommissioning", "dispensing", "destroying", "retail_selling"}


def _expand(events: list[EpcisEvent]) -> tuple[dict[str, set[str]], list[dict[str, Any]]]:
    """Aggregation parent → children (latest ADD minus DELETE), plus aggregation conflicts."""
    children: dict[str, set[str]] = defaultdict(set)
    parent_of: dict[str, str] = {}
    conflicts = []
    for e in events:
        if e.type != "AggregationEvent" or not e.parent:
            continue
        if e.action == "ADD":
            for c in e.child_epcs:
                if c in parent_of and parent_of[c] != e.parent:
                    conflicts.append({"epc": c, "parents": [parent_of[c], e.parent], "time": e.event_time})
                parent_of[c] = e.parent
                children[e.parent].add(c)
        elif e.action == "DELETE":
            for c in e.child_epcs or list(children[e.parent]):
                children[e.parent].discard(c)
                parent_of.pop(c, None)
    return children, conflicts


def _ours(e: EpcisEvent, our_glns: set[str]) -> bool:
    """A receiving event is ours when its destination, business location or read point is one of our GLNs."""
    if e.destination and e.destination in our_glns:
        return True
    for uri in (e.biz_location, e.read_point):
        if uri and parse_epc(uri).get("gln") in our_glns:
            return True
    return e.destination is None and e.biz_location is None and e.read_point is None


def _units(epcs: list[str], children: dict[str, set[str]]) -> set[str]:
    out: set[str] = set()
    stack = list(epcs)
    while stack:
        x = stack.pop()
        if x in children and children[x]:
            stack.extend(children[x])
        if "sgtin" in x or not (x in children and children[x]):
            out.add(x)
    return {u for u in out if ":sscc:" not in u}


def verify(events: list[EpcisEvent], *, our_glns: set[str], recalled_lots: set[str] | None = None,
           recalled_serials: set[str] | None = None, store: DocumentStore | None = None, as_of: datetime | None = None,
           grace_days: int = 5) -> dict[str, Any]:
    recalled_lots = recalled_lots or set()
    recalled_serials = recalled_serials or set()
    events = sorted(events, key=lambda e: e.event_time)
    as_of = as_of or (events[-1].event_time if events else datetime.now())
    children, conflicts = _expand(events)
    commissioned: dict[str, list[EpcisEvent]] = defaultdict(list)
    shipped_to_us: dict[str, EpcisEvent] = {}
    received: dict[str, EpcisEvent] = {}
    decommissioned: dict[str, EpcisEvent] = {}
    lot_of: dict[str, str | None] = {}
    exp_of: dict[str, date | None] = {}
    issues: list[dict[str, Any]] = []

    def add(kind: str, epc: str | None, ev: EpcisEvent | None = None, **extra: Any) -> None:
        sev, meaning, action = SERIAL_CHECKS[kind]
        p = parse_epc(epc) if epc else {}
        issues.append({"kind": kind, "severity": sev, "epc": epc, "gtin": p.get("gtin"), "serial": p.get("serial"),
                       "lot": lot_of.get(epc or "") if epc else None, "event_time": ev.event_time if ev else None,
                       "biz_step": ev.biz_step if ev else None, "source": ev.source if ev else None,
                       "po": (ev.biz_transactions.get("po") if ev else None), "meaning": meaning, "recommended_action": action, **extra})

    for e in events:
        if e.type == "AggregationEvent":
            continue
        units = _units(e.epcs, children) if e.biz_step in ("shipping", "receiving") else set(e.epcs)
        if e.biz_step == "commissioning" and e.action == "ADD":
            for u in e.epcs:
                commissioned[u].append(e)
                lot_of[u], exp_of[u] = e.lot, e.expiry
            continue
        if e.biz_step == "shipping":
            if not e.biz_transactions:
                add("missing_transaction_info", None, e, shipment_epcs=len(e.epcs))
            if e.destination in our_glns:
                for u in units:
                    shipped_to_us[u] = e
        elif e.biz_step == "receiving" and _ours(e, our_glns):
            for u in units:
                received[u] = e
        elif e.biz_step in _DECOM:
            for u in units:
                decommissioned[u] = e
            continue
        for u in units:
            if u in decommissioned and decommissioned[u].event_time < e.event_time:
                add("decommissioned_in_supply", u, e, decommissioned_at=decommissioned[u].event_time)
            exp = exp_of.get(u) or e.expiry
            if exp and e.event_time.date() > exp:
                add("expired", u, e, expiry=str(exp))
    seen_units = set(shipped_to_us) | set(received)
    for u in sorted(seen_units | set(commissioned)):
        p = parse_epc(u)
        if not p.get("valid"):
            add("invalid_identifier", u, received.get(u) or shipped_to_us.get(u))
            continue
        if u in seen_units and u not in commissioned:
            add("not_commissioned", u, received.get(u) or shipped_to_us.get(u))
        if len(commissioned.get(u, [])) > 1:
            add("duplicate_commissioning", u, commissioned[u][-1], times=len(commissioned[u]))
        if (lot_of.get(u) and lot_of[u] in recalled_lots) or u in recalled_serials:
            if u in seen_units:
                add("recalled", u, received.get(u) or shipped_to_us.get(u))
    for u, e in received.items():
        if u not in shipped_to_us:
            add("received_not_shipped", u, e)
    for u, e in shipped_to_us.items():
        if u not in received and (as_of - e.event_time).days > grace_days:
            add("shipped_not_received", u, e, days_since_shipped=(as_of - e.event_time).days)
    for c in conflicts:
        add("aggregation_conflict", c["epc"], None, parents=c["parents"])
    # ---- reconcile serial counts with ship notices for the same PO ----------------------------------------------
    if store is not None:
        by_po_gtin: dict[tuple[str, str], int] = defaultdict(int)
        for u, e in shipped_to_us.items():
            po = e.biz_transactions.get("po")
            g = parse_epc(u).get("gtin")
            if po and g:
                by_po_gtin[(po, g)] += 1
        for d in store.find(DocType.ASN):
            for ln in d.lines:
                po = ln.ref_po or d.ref_po
                if not (po and ln.gtin):
                    continue
                n = by_po_gtin.get((po, ln.gtin.zfill(14)))
                if n is not None and abs(n - ln.qty) >= 1:
                    add("asn_epcis_mismatch", None, None, po=po, gtin_asn=ln.gtin, asn_qty=ln.qty, serials_shipped=n)
    df = pd.DataFrame(issues)
    sev_rank = {"critical": 0, "high": 1, "medium": 2, "low": 3}
    if not df.empty:
        df = df.sort_values(["severity", "kind"], key=lambda s: s.map(sev_rank) if s.name == "severity" else s).reset_index(drop=True)
    suspect = df[df["kind"].isin(["not_commissioned", "duplicate_commissioning", "decommissioned_in_supply", "invalid_identifier"])] if not df.empty else df
    return {
        "issues": df,
        "summary": {
            "events": len(events), "units_commissioned": len(commissioned), "units_shipped_to_us": len(shipped_to_us),
            "units_received": len(received), "issues": int(len(df)),
            "by_kind": df["kind"].value_counts().to_dict() if not df.empty else {},
            "suspect_units": int(suspect["epc"].nunique()) if not suspect.empty else 0,
            "quarantine": sorted(set(suspect["epc"].dropna()))[:50] if not suspect.empty else [],
        },
    }
