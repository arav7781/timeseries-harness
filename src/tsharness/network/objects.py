"""Canonical B2B objects. Every inbound format (X12, EDIFACT, EPCIS, CSV, JSON/API) is mapped to these, so the
rest of the harness (validation, matching, scorecards, rules, agents) is format-independent."""

from __future__ import annotations

import hashlib
import json
from datetime import date, datetime
from enum import Enum
from typing import Any

from pydantic import BaseModel, Field


class DocType(str, Enum):
    PURCHASE_ORDER = "purchase_order"  # X12 850 / EDIFACT ORDERS
    PO_ACK = "po_ack"  # X12 855 / EDIFACT ORDRSP
    ASN = "asn"  # X12 856 / EDIFACT DESADV (advance ship notice)
    INVOICE = "invoice"  # X12 810 / EDIFACT INVOIC
    RECEIPT = "receipt"  # goods receipt (WMS/ERP), internal
    INVENTORY_ADVICE = "inventory_advice"  # X12 846 / EDIFACT INVRPT
    CUSTOMER_ORDER = "customer_order"  # an inbound 850 from a customer (order-to-cash)


DOC_DESCRIPTIONS = {
    "purchase_order": "Buyer's order to a supplier: items, quantities, prices, requested delivery date (X12 850 / EDIFACT ORDERS).",
    "po_ack": "Supplier's response to a PO: accepted, changed (qty/date/price) or rejected per line (X12 855 / EDIFACT ORDRSP).",
    "asn": "Advance ship notice: what was shipped, when, in which pallets/cases (SSCC), lots and expiry (X12 856 / EDIFACT DESADV).",
    "invoice": "Supplier's bill for a PO (X12 810 / EDIFACT INVOIC); paid only after matching PO, shipment and receipt.",
    "receipt": "Goods receipt recorded by our warehouse: what physically arrived, when, which lots.",
    "inventory_advice": "Partner's stock position report (X12 846 / EDIFACT INVRPT), e.g. a CMO or 3PL's on-hand.",
    "customer_order": "A customer's order to us (order-to-cash): promised from available-to-promise inventory.",
}


UNSENT_PO_STATUSES = {"draft", "validated", "needs_review", "rejected_by_checks", "approved", "rejected", "cancelled"}


def is_issued(doc: Document) -> bool:
    """A PO counts as issued to the supplier (supply in flight, scorecards) once sent — not while drafted/approved."""
    return doc.status not in UNSENT_PO_STATUSES


class Line(BaseModel):
    line_no: str
    item: str | None = Field(default=None, description="Our item id (buyer part / SKU)")
    gtin: str | None = None
    vendor_item: str | None = None
    description: str | None = None
    qty: float = 0.0
    uom: str = "EA"
    unit_price: float | None = None
    ref_po: str | None = None
    lot: str | None = None
    expiry: date | None = None
    serials: list[str] = Field(default_factory=list)
    sscc: str | None = None
    status: str | None = Field(default=None, description="Ack line status: accepted / changed / rejected / backordered")
    promised_date: date | None = None
    location: str | None = None

    @property
    def amount(self) -> float:
        return round(self.qty * (self.unit_price or 0.0), 2)


class Document(BaseModel):
    doc_id: str = ""
    doc_type: DocType
    number: str = Field(description="Business number: PO no., invoice no., shipment id, receipt no.")
    sender: str = Field(description="Sending partner id (resolved from GLN/ISA id when known)")
    receiver: str = ""
    ref_po: str | None = None
    issue_date: date | None = None
    requested_date: date | None = None
    ship_date: date | None = None
    delivery_date: date | None = None
    currency: str = "USD"
    total: float | None = None
    status: str = "received"
    lines: list[Line] = Field(default_factory=list)
    source_format: str = "json"
    received_at: datetime = Field(default_factory=datetime.now)
    extra: dict[str, Any] = Field(default_factory=dict)

    def model_post_init(self, __context: Any) -> None:
        if not self.doc_id:
            key = f"{self.doc_type.value}|{self.sender}|{self.number}"
            self.doc_id = "doc_" + hashlib.sha1(key.encode()).hexdigest()[:12]

    @property
    def value(self) -> float:
        """Always derived from the lines when they carry prices (``total`` is the document's *stated* total)."""
        if any(ln.unit_price is not None for ln in self.lines):
            return round(sum(ln.amount for ln in self.lines), 2)
        return float(self.total or 0.0)

    def brief(self) -> dict[str, Any]:
        return {"doc_id": self.doc_id, "type": self.doc_type.value, "number": self.number, "sender": self.sender,
                "receiver": self.receiver, "ref_po": self.ref_po, "issue_date": str(self.issue_date) if self.issue_date else None,
                "lines": len(self.lines), "qty": round(sum(ln.qty for ln in self.lines), 2), "value": round(self.value, 2),
                "status": self.status, "format": self.source_format}


class EpcisEvent(BaseModel):
    """GS1 EPCIS 2.0 event (Object, Aggregation, Transaction or Transformation), normalized."""

    event_id: str = ""
    type: str = "ObjectEvent"
    event_time: datetime
    action: str = "OBSERVE"  # ADD / OBSERVE / DELETE
    biz_step: str | None = None  # commissioning / packing / shipping / receiving / decommissioning / dispensing ...
    disposition: str | None = None
    epcs: list[str] = Field(default_factory=list)
    parent: str | None = None
    child_epcs: list[str] = Field(default_factory=list)
    read_point: str | None = None
    biz_location: str | None = None
    source: str | None = None  # owning party GLN
    destination: str | None = None
    biz_transactions: dict[str, str] = Field(default_factory=dict)  # type -> id (po, desadv, inv)
    lot: str | None = None
    expiry: date | None = None

    def model_post_init(self, __context: Any) -> None:
        if not self.event_id:
            raw = json.dumps([self.type, str(self.event_time), self.action, self.biz_step, sorted(self.epcs), self.parent,
                              sorted(self.child_epcs)], default=str)
            self.event_id = "ev_" + hashlib.sha1(raw.encode()).hexdigest()[:12]

    @property
    def all_epcs(self) -> list[str]:
        return [*self.epcs, *self.child_epcs]
