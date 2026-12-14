"""Partner registry (who we trade with, identifiers, channels, contract terms) and the document store (every
inbound/outbound B2B document and EPCIS event, deduplicated, indexed by PO, emitting object events)."""

from __future__ import annotations

import json
import threading
from collections.abc import Callable
from datetime import date
from pathlib import Path
from typing import Any, Literal

import pandas as pd
from pydantic import BaseModel, Field

from tsharness.network.objects import DocType, Document, EpcisEvent

Role = Literal["supplier", "customer", "cmo", "3pl", "carrier", "wholesaler", "dispenser", "manufacturer", "self"]


class ContractTerm(BaseModel):
    item: str
    gtin: str | None = None
    vendor_item: str | None = None
    unit_price: float
    currency: str = "USD"
    moq: float = 0.0
    pack_size: float = 1.0
    lead_time_days: float = 14.0
    preferred: bool = True
    capacity_per_week: float | None = None


class Partner(BaseModel):
    id: str
    name: str
    roles: list[Role] = Field(default_factory=lambda: ["supplier"])
    identifiers: dict[str, str] = Field(default_factory=dict, description="gln / duns / x12 / edifact / ...")
    channel: Literal["x12", "edifact", "epcis", "api", "portal", "email", "csv"] = "x12"
    status: Literal["active", "onboarding", "suspended"] = "active"
    country: str | None = None
    contacts: list[dict[str, str]] = Field(default_factory=list)
    terms: list[ContractTerm] = Field(default_factory=list)
    payment_terms_days: int = 30
    price_tolerance_pct: float = 2.0
    qty_tolerance_pct: float = 2.0
    otif_grace_days: int = 1
    notes: str = ""

    def term_for(self, item: str | None = None, gtin: str | None = None) -> ContractTerm | None:
        for t in self.terms:
            if (item and t.item == item) or (gtin and t.gtin == gtin):
                return t
        return None


class PartnerRegistry:
    """Persisted JSON registry. ``resolve`` maps any identifier (GLN, ISA id, DUNS, name) to the partner id."""

    def __init__(self, path: Path | None = None) -> None:
        self.path = path
        self._p: dict[str, Partner] = {}
        self._lock = threading.Lock()
        if path and path.exists():
            for d in json.loads(path.read_text()):
                p = Partner.model_validate(d)
                self._p[p.id] = p

    def _save(self) -> None:
        if self.path:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            self.path.write_text(json.dumps([p.model_dump(mode="json") for p in self._p.values()], indent=1))

    def upsert(self, p: Partner) -> Partner:
        with self._lock:
            self._p[p.id] = p
            self._save()
        return p

    def get(self, pid: str) -> Partner | None:
        return self._p.get(pid) or self._p.get(self.resolve(pid) or "")

    def resolve(self, ident: str | None) -> str | None:
        if not ident:
            return None
        ident = str(ident).strip()
        if ident in self._p:
            return ident
        low = ident.lower()
        for p in self._p.values():
            if ident in p.identifiers.values() or p.name.lower() == low:
                return p.id
        return None

    def resolver(self) -> Callable[[str], str]:
        return lambda x: self.resolve(x) or x

    def list(self, role: str | None = None) -> list[Partner]:
        return [p for p in self._p.values() if role is None or role in p.roles]

    def suppliers_for(self, item: str | None = None, gtin: str | None = None) -> list[tuple[Partner, ContractTerm]]:
        out = []
        for p in self._p.values():
            t = p.term_for(item, gtin)
            if t is not None and p.status == "active":
                out.append((p, t))
        return sorted(out, key=lambda pt: (not pt[1].preferred, pt[1].unit_price))

    def terms_frame(self) -> pd.DataFrame:
        rows = [{"partner": p.id, "partner_name": p.name, **t.model_dump()} for p in self._p.values() for t in p.terms]
        return pd.DataFrame(rows)


class DocumentStore:
    """Append-only (per document) JSONL store with in-memory indexes. Re-sending a document with the same
    (type, sender, number) replaces it and is reported as an update (``object/updated``)."""

    def __init__(self, root: Path | None = None, on_event: Callable[[str, dict[str, Any]], None] | None = None) -> None:
        self.root = root
        self.on_event = on_event
        self._docs: dict[str, Document] = {}
        self._events: dict[str, EpcisEvent] = {}
        self._lock = threading.Lock()
        if root:
            root.mkdir(parents=True, exist_ok=True)
            for f, target, model in ((root / "documents.jsonl", self._docs, Document), (root / "epcis.jsonl", self._events, EpcisEvent)):
                if f.exists():
                    for line in f.read_text().splitlines():
                        if line.strip():
                            o = model.model_validate_json(line)
                            target[o.doc_id if isinstance(o, Document) else o.event_id] = o  # type: ignore[index]

    def _append(self, name: str, obj: BaseModel) -> None:
        if self.root:
            with (self.root / name).open("a") as fh:
                fh.write(obj.model_dump_json() + "\n")

    def add(self, doc: Document) -> tuple[Document, bool]:
        with self._lock:
            existing = self._docs.get(doc.doc_id)
            is_new = existing is None
            if existing is not None and existing.model_dump(exclude={"received_at"}) == doc.model_dump(exclude={"received_at"}):
                return existing, False
            self._docs[doc.doc_id] = doc
            self._append("documents.jsonl", doc)
        if self.on_event:
            self.on_event("object/created" if is_new else "object/updated", {"object": "document", **doc.brief()})
        return doc, is_new

    def set_status(self, doc_id: str, status: str, **extra: Any) -> Document:
        with self._lock:
            d = self._docs[doc_id]
            d.status = status
            d.extra.update(extra)
            self._append("documents.jsonl", d)
        if self.on_event:
            self.on_event("object/updated", {"object": "document", **d.brief()})
        return d

    def add_events(self, events: list[EpcisEvent]) -> int:
        new = 0
        with self._lock:
            for e in events:
                if e.event_id not in self._events:
                    self._events[e.event_id] = e
                    self._append("epcis.jsonl", e)
                    new += 1
        if new and self.on_event:
            steps = sorted({e.biz_step or "" for e in events})
            self.on_event("object/created", {"object": "epcis", "events": new, "biz_steps": steps})
        return new

    def get(self, doc_id: str) -> Document:
        return self._docs[doc_id]

    def find(self, doc_type: DocType | str | None = None, number: str | None = None, partner: str | None = None,
             ref_po: str | None = None, status: str | None = None) -> list[Document]:
        dt = DocType(doc_type) if doc_type else None
        out = []
        for d in self._docs.values():
            if dt and d.doc_type != dt:
                continue
            if number and d.number != number:
                continue
            if partner and partner not in (d.sender, d.receiver):
                continue
            if ref_po and not (d.ref_po == ref_po or d.number == ref_po and d.doc_type == DocType.PURCHASE_ORDER
                               or any(ln.ref_po == ref_po for ln in d.lines)):
                continue
            if status and d.status != status:
                continue
            out.append(d)
        return sorted(out, key=lambda d: (d.issue_date or date.min, d.number))

    def events(self) -> list[EpcisEvent]:
        return sorted(self._events.values(), key=lambda e: e.event_time)

    def lines_frame(self, doc_type: DocType | str | None = None) -> pd.DataFrame:
        rows = []
        for d in self.find(doc_type):
            for ln in d.lines:
                rows.append({"doc_id": d.doc_id, "doc_type": d.doc_type.value, "number": d.number, "sender": d.sender,
                             "receiver": d.receiver, "ref_po": ln.ref_po or d.ref_po or (d.number if d.doc_type == DocType.PURCHASE_ORDER else None),
                             "issue_date": d.issue_date, "requested_date": d.requested_date, "ship_date": d.ship_date,
                             "delivery_date": d.delivery_date, "status": d.status, "line_no": ln.line_no, "item": ln.item,
                             "gtin": ln.gtin, "qty": ln.qty, "uom": ln.uom, "unit_price": ln.unit_price, "line_status": ln.status,
                             "promised_date": ln.promised_date, "lot": ln.lot, "expiry": ln.expiry, "sscc": ln.sscc,
                             "location": ln.location, "received_at": d.received_at})
        return pd.DataFrame(rows)

    def stats(self) -> dict[str, Any]:
        by_type: dict[str, int] = {}
        for d in self._docs.values():
            by_type[d.doc_type.value] = by_type.get(d.doc_type.value, 0) + 1
        return {"documents": len(self._docs), "by_type": by_type, "epcis_events": len(self._events)}


def normalize_items(docs: list[Document], registry: PartnerRegistry) -> list[Document]:
    """Fill our item id from GTIN / vendor item using contract terms (partners often only send their own codes)."""
    for d in docs:
        p = registry.get(d.sender) or registry.get(d.receiver)
        for ln in d.lines:
            if ln.item:
                continue
            for cand in ([p] if p else []) + registry.list():
                for t in cand.terms:
                    if (ln.gtin and t.gtin and ln.gtin.zfill(14) == t.gtin.zfill(14)) or (ln.vendor_item and t.vendor_item == ln.vendor_item):
                        ln.item = t.item
                        break
                if ln.item:
                    break
    return docs
