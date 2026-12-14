"""Synthetic trading network around a planning dataset's items and locations: partners with contracts, half a year
of POs → acks → ship notices → receipts → invoices in each partner's real format (X12 / EDIFACT), open POs in
flight, customer orders, and serialized EPCIS events for pharma items — with *known* injected problems (late and
short shipments, price mismatches, a duplicate invoice, unserialized/cloned/diverted serials, a recalled lot) so
every detection can be checked against ground truth."""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

from tsharness.network.edi import write_edifact, write_epcis, write_x12
from tsharness.network.gs1 import make_gln, make_gtin, make_sscc, sgln_urn, sgtin_urn, sscc_urn
from tsharness.network.objects import DocType, Document, EpcisEvent, Line
from tsharness.network.registry import ContractTerm, Partner

BUYER = "BUYER"
BUYER_GLN = make_gln("0614141", "00001")

SUPPLIERS = [
    # id, name, channel, contract lead time (days), realised mean extra days, realised std days, otif bias
    ("SUP1", "Acme Foods Inc.", "x12", 14, 0.5, 1.5),
    ("SUP2", "Northwind Supply Co.", "x12", 21, 5.0, 4.0),
    ("SUP3", "EuroPack GmbH", "edifact", 28, 2.0, 3.0),
    ("CMO1", "Helix Pharma CMO", "x12", 21, 1.0, 2.0),
]
ALT = ("SUP4", "Backup Distributors LLC", "x12", 7, 0.5, 1.0)
CUSTOMERS = [("CUST1", "MegaMart Wholesale", 1), ("CUST2", "Corner Pharmacy Group", 3)]


@dataclass
class NetworkData:
    partners: list[Partner]
    outbound_pos: list[Document]
    inbound: dict[str, str]  # filename -> raw text (X12 / EDIFACT / EPCIS JSON)
    receipts: pd.DataFrame
    customer_orders: dict[str, str]
    epcis: dict[str, Any]
    truth: dict[str, Any] = field(default_factory=dict)
    today: date = field(default_factory=date.today)

    def save(self, d: Path) -> dict[str, str]:
        d = Path(d)
        (d / "inbound").mkdir(parents=True, exist_ok=True)
        (d / "customer_orders").mkdir(parents=True, exist_ok=True)
        (d / "partners.json").write_text(json.dumps([p.model_dump(mode="json") for p in self.partners], indent=1))
        (d / "purchase_orders.json").write_text(json.dumps([p.model_dump(mode="json") for p in self.outbound_pos], indent=1, default=str))
        for name, raw in self.inbound.items():
            (d / "inbound" / name).write_text(raw)
        for name, raw in self.customer_orders.items():
            (d / "customer_orders" / name).write_text(raw)
        self.receipts.to_csv(d / "receipts.csv", index=False)
        (d / "epcis.json").write_text(json.dumps(self.epcis, indent=1, default=str))
        (d / "truth.json").write_text(json.dumps(self.truth, indent=1, default=str))
        return {"dir": str(d), "partners": str(d / "partners.json"), "purchase_orders": str(d / "purchase_orders.json"),
                "inbound": str(d / "inbound"), "receipts": str(d / "receipts.csv"), "customer_orders": str(d / "customer_orders"),
                "epcis": str(d / "epcis.json"), "truth": str(d / "truth.json")}


def generate_network(items: list[str], locations: list[str], *, today: date | None = None, weeks: int = 26, seed: int = 0,
                     pharma_items: int = 1, base_qty: float = 200.0) -> NetworkData:
    rng = np.random.default_rng(seed)
    today = today or date.today()
    items = list(items)
    partners: list[Partner] = []
    sup_of: dict[str, tuple] = {}
    pharma = set(items[-pharma_items:]) if pharma_items else set()
    gtin = {}
    for i, it in enumerate(items):
        gtin[it] = make_gtin("0312345" if it in pharma else "0614141", f"{i + 1:05d}")
    price = {it: round(float(rng.uniform(2, 20)), 2) for it in items}
    # assign primary suppliers (pharma → CMO1)
    regular = [s for s in SUPPLIERS if s[0] != "CMO1"]
    for i, it in enumerate(items):
        sup_of[it] = SUPPLIERS[3] if it in pharma else regular[i % len(regular)]
    for sid, name, ch, lt, _, _ in [*SUPPLIERS, ALT]:
        terms = []
        for it in items:
            if sup_of[it][0] == sid:
                terms.append(ContractTerm(item=it, gtin=gtin[it], vendor_item=f"{sid}-{it}", unit_price=price[it], lead_time_days=lt,
                                          moq=24 if it in pharma else 50, pack_size=12 if it in pharma else 10,
                                          capacity_per_week=None))
            elif sid == "SUP4" and items.index(it) % 2 == 0 and it not in pharma:
                terms.append(ContractTerm(item=it, gtin=gtin[it], vendor_item=f"{sid}-{it}", unit_price=round(price[it] * 1.08, 2),
                                          lead_time_days=lt, moq=20, pack_size=10, preferred=False, capacity_per_week=150))
        partners.append(Partner(id=sid, name=name, roles=["cmo", "manufacturer"] if sid == "CMO1" else ["supplier"],
                                identifiers={"gln": make_gln("0" + str(700000 + len(partners)), f"{len(partners) + 1:05d}"), "x12": f"{sid}ISA",
                                             "edifact": f"{sid}EDI"},
                                channel="edifact" if ch == "edifact" else "x12", country="DE" if sid == "SUP3" else "US", terms=terms))
    for cid, name, _ in CUSTOMERS:
        partners.append(Partner(id=cid, name=name, roles=["customer", "dispenser" if "Pharmacy" in name else "wholesaler"],
                                identifiers={"gln": make_gln("0" + str(800000 + len(partners)), "00001"), "x12": f"{cid}ISA"}, channel="x12"))
    partners.append(Partner(id=BUYER, name="Our company", roles=["self"], identifiers={"gln": BUYER_GLN, "x12": "BUYERISA", "edifact": "BUYEREDI"},
                            channel="api"))
    pgln = {p.id: p.identifiers["gln"] for p in partners}

    truth: dict[str, Any] = {"late_lines": [], "short_shipments": [], "price_mismatch_invoices": [], "duplicate_invoices": [],
                             "over_invoiced": [], "asn_receipt_mismatch": [], "missing_acks": [], "serial": {}}
    pos: list[Document] = []
    inbound: dict[str, str] = {}
    receipts: list[dict[str, Any]] = []
    ctl = 1
    start = today - timedelta(weeks=weeks)
    po_no = 1
    epcis_events: list[EpcisEvent] = []
    serial_counter = 100000
    lots: list[str] = []
    for w in range(weeks + 3):
        issue = start + timedelta(weeks=w)
        if issue > today:
            break
        for si, (sid, name, ch, lt, extra, sd) in enumerate(SUPPLIERS):
            if (w + si) % 2:
                continue  # each supplier gets a PO every two weeks
            my_items = [it for it in items if sup_of[it][0] == sid]
            if not my_items:
                continue
            loc = locations[(w + po_no) % len(locations)]
            lines = []
            for j, it in enumerate(my_items):
                q = float(np.ceil(rng.uniform(0.6, 1.4) * (36 if it in pharma else base_qty) / (12 if it in pharma else 10)) * (12 if it in pharma else 10))
                lines.append(Line(line_no=str(j + 1), item=it, gtin=gtin[it], vendor_item=f"{sid}-{it}", qty=q, unit_price=price[it], location=loc))
            po = Document(doc_type=DocType.PURCHASE_ORDER, number=f"PO{po_no:05d}", sender=BUYER, receiver=sid, issue_date=issue,
                          requested_date=issue + timedelta(days=lt), lines=lines, status="sent", source_format="erp", extra={"location": loc})
            po_no += 1
            pos.append(po)
            writer = write_edifact if ch == "edifact" else write_x12
            sender_id = f"{sid}EDI" if ch == "edifact" else f"{sid}ISA"
            # ---- acknowledgement
            if rng.random() < 0.04 and issue < today - timedelta(days=7):
                truth["missing_acks"].append(po.number)
            else:
                ack_lines = []
                for ln in lines:
                    r = rng.random()
                    st, q2 = ("accepted", ln.qty)
                    if r < 0.08:
                        st, q2 = "changed", float(max(ln.qty - 10 * rng.integers(1, 4), 10))
                    ack_lines.append(Line(line_no=ln.line_no, item=ln.item, gtin=ln.gtin, vendor_item=ln.vendor_item, qty=q2, unit_price=ln.unit_price,
                                          status=st, promised_date=po.requested_date + timedelta(days=int(max(0, round(extra)))) if st == "changed" else None))
                ack_lag = int(rng.choice([0, 1, 1, 2, 4 if sid == "SUP2" else 1]))
                ack = Document(doc_type=DocType.PO_ACK, number=f"SO-{sid}-{po_no}", ref_po=po.number, sender=sid, receiver=BUYER,
                               issue_date=issue + timedelta(days=ack_lag), lines=ack_lines)
                inbound[f"{sid}_855_{po.number}.{'edi' if ch == 'edifact' else 'x12'}"] = writer(ack, sender_id, "BUYER", ctl)
                ctl += 1
                lines_q = {a.item: a.qty for a in ack_lines}
            if po.number in truth["missing_acks"]:
                lines_q = {ln.item: ln.qty for ln in lines}
            # ---- shipment / receipt / invoice (only if delivered by today)
            realised = max(3, int(round(lt + rng.normal(extra, sd))))
            delivery = issue + timedelta(days=realised)
            ship = delivery - timedelta(days=2)
            if ship > today:
                continue  # still open: no ASN yet
            asn_lines, rec_lines = [], []
            sscc = make_sscc("0614141", f"{rng.integers(10**8, 10**9 - 1):09d}")
            for ln in lines:
                q = lines_q.get(ln.item, ln.qty)
                if rng.random() < 0.06:
                    q2 = float(max(q - 10 * rng.integers(1, 5), 0))
                    truth["short_shipments"].append({"po": po.number, "item": ln.item, "ordered": ln.qty, "shipped": q2})
                    q = q2
                lot = f"L{issue:%y%m}{ln.line_no}{sid[-1]}"
                exp = issue + timedelta(days=540)
                asn_lines.append(Line(line_no=ln.line_no, item=ln.item, gtin=ln.gtin, vendor_item=ln.vendor_item, qty=q, ref_po=po.number,
                                      lot=lot, expiry=exp, sscc=sscc))
                rq = q
                if rng.random() < 0.04 and q > 10:
                    rq = q - 10
                    truth["asn_receipt_mismatch"].append({"po": po.number, "item": ln.item, "asn": q, "received": rq})
                rec_lines.append((ln.item, rq, lot))
                if delivery > po.requested_date + timedelta(days=1):
                    truth["late_lines"].append({"po": po.number, "item": ln.item, "days_late": (delivery - po.requested_date).days})
                if ln.item in pharma and delivery <= today:
                    lots.append(lot)
            if delivery > today:
                asn = Document(doc_type=DocType.ASN, number=f"SH-{sid}-{po.number}", ref_po=po.number, sender=sid, receiver=BUYER,
                               issue_date=ship, ship_date=ship, delivery_date=delivery, lines=asn_lines)
                inbound[f"{sid}_856_{po.number}.{'edi' if ch == 'edifact' else 'x12'}"] = writer(asn, sender_id, "BUYER", ctl)
                ctl += 1
                continue  # in transit
            asn = Document(doc_type=DocType.ASN, number=f"SH-{sid}-{po.number}", ref_po=po.number, sender=sid, receiver=BUYER,
                           issue_date=ship, ship_date=ship, delivery_date=delivery, lines=asn_lines)
            inbound[f"{sid}_856_{po.number}.{'edi' if ch == 'edifact' else 'x12'}"] = writer(asn, sender_id, "BUYER", ctl)
            ctl += 1
            for k, (it, rq, lot) in enumerate(rec_lines):
                receipts.append({"receipt_no": f"GR{po_no:05d}", "po": po.number, "supplier": sid, "date": delivery.isoformat(), "item": it,
                                 "qty": rq, "lot": lot, "location": loc})
            # ---- invoice a few days after shipment
            inv_lines = []
            for ln, a in zip(lines, asn_lines):
                p_ = ln.unit_price or 0.0
                q = a.qty
                if rng.random() < 0.05:
                    p_ = round(p_ * float(rng.uniform(1.04, 1.09)), 2)
                    truth["price_mismatch_invoices"].append(f"INV-{po.number}")
                if any(s["po"] == po.number and s["item"] == ln.item for s in truth["short_shipments"]) and rng.random() < 0.6:
                    q = ln.qty  # bills for the ordered qty although short-shipped
                    truth["over_invoiced"].append(f"INV-{po.number}")
                inv_lines.append(Line(line_no=ln.line_no, item=ln.item, gtin=ln.gtin, vendor_item=ln.vendor_item, qty=q, unit_price=p_, ref_po=po.number))
            inv = Document(doc_type=DocType.INVOICE, number=f"INV-{po.number}", ref_po=po.number, sender=sid, receiver=BUYER,
                           issue_date=ship + timedelta(days=3), lines=inv_lines)
            if ship + timedelta(days=3) <= today:
                inbound[f"{sid}_810_{inv.number}.{'edi' if ch == 'edifact' else 'x12'}"] = writer(inv, sender_id, "BUYER", ctl)
                ctl += 1
            # ---- serialized pharma: EPCIS commissioning → packing → shipping → receiving
            for (it, rq, lot), a in zip(rec_lines, asn_lines):
                if it not in pharma:
                    continue
                n = int(a.qty)
                serials = [sgtin_urn(gtin[it], str(serial_counter + k)) for k in range(n)]
                serial_counter += n
                t0 = datetime.combine(issue + timedelta(days=5), datetime.min.time())
                cmo_loc = sgln_urn(pgln["CMO1"])
                epcis_events.append(EpcisEvent(type="ObjectEvent", event_time=t0, action="ADD", biz_step="commissioning", disposition="active",
                                               epcs=serials, read_point=cmo_loc, biz_location=cmo_loc, lot=lot, expiry=a.expiry))
                sscc_urn_ = sscc_urn(a.sscc) if a.sscc else None
                epcis_events.append(EpcisEvent(type="AggregationEvent", event_time=t0 + timedelta(hours=2), action="ADD", biz_step="packing",
                                               parent=sscc_urn_, child_epcs=serials, read_point=cmo_loc))
                epcis_events.append(EpcisEvent(type="ObjectEvent", event_time=datetime.combine(ship, datetime.min.time()), action="OBSERVE",
                                               biz_step="shipping", disposition="in_transit", epcs=[sscc_urn_], source=pgln["CMO1"],
                                               destination=BUYER_GLN, read_point=cmo_loc, biz_transactions={"po": po.number}))
                epcis_events.append(EpcisEvent(type="ObjectEvent", event_time=datetime.combine(delivery, datetime.min.time()) + timedelta(hours=9),
                                               action="OBSERVE", biz_step="receiving", disposition="in_progress", epcs=list(serials),
                                               read_point=sgln_urn(BUYER_GLN), biz_location=sgln_urn(BUYER_GLN), destination=BUYER_GLN))
    # ---- inject serialization problems into the last receiving events -----------------------------------------------
    recv = [e for e in epcis_events if e.biz_step == "receiving"]
    comm = [e for e in epcis_events if e.biz_step == "commissioning"]
    ser_truth: dict[str, list[str]] = {"not_commissioned": [], "duplicate_commissioning": [], "shipped_not_received": [],
                                       "received_not_shipped": [], "recalled_lot": []}
    if recv and comm:
        g = gtin[sorted(pharma)[0]]
        fake = [sgtin_urn(g, str(990000 + k)) for k in range(2)]  # received + "shipped" (inside a shipment) but never commissioned
        recv[-1].epcs.extend(fake)
        last_ship = [e for e in epcis_events if e.biz_step == "shipping"][-1]
        agg = [e for e in epcis_events if e.type == "AggregationEvent" and e.parent == last_ship.epcs[0]][-1]
        agg.child_epcs.extend(fake)
        ser_truth["not_commissioned"] = fake
        dup = comm[0].epcs[0]
        comm[-1].epcs.append(dup)  # cloned serial commissioned twice
        ser_truth["duplicate_commissioning"] = [dup]
        missing = recv[-2 if len(recv) > 1 else -1].epcs[:3]
        recv[-2 if len(recv) > 1 else -1].epcs = recv[-2 if len(recv) > 1 else -1].epcs[3:]
        ser_truth["shipped_not_received"] = missing
        stray = sgtin_urn(g, "555555")
        comm[-1].epcs.append(stray)
        recv[-1].epcs.append(stray)  # commissioned and received, but in no shipment to us
        ser_truth["received_not_shipped"] = [stray]
        for e in (comm[-1],):
            e.event_id = ""
            e.model_post_init(None)
        ser_truth["recalled_lot"] = [comm[0].lot] if comm[0].lot else []
    truth["serial"] = ser_truth
    truth["recalled_lots"] = ser_truth["recalled_lot"]
    # ---- duplicate invoice: resend one invoice under a new number with the same PO and amount
    inv_files = [k for k in inbound if "_810_" in k]
    if inv_files:
        k = inv_files[len(inv_files) // 2]
        raw = inbound[k]
        num = k.split("_810_")[1].rsplit(".", 1)[0]
        stem, ext = k.rsplit(".", 1)
        inbound[f"{stem}_resend.{ext}"] = raw.replace(num, num + "-R")  # sorts (arrives) after the original
        truth["duplicate_invoices"].append(num + "-R")
    # ---- customer orders for the next weeks (O2C)
    cust: dict[str, str] = {}
    for k in range(8):
        cid, cname, _ = CUSTOMERS[k % 2]
        req = today + timedelta(days=int(rng.integers(2, 20)))
        sel = rng.choice(items, size=min(3, len(items)), replace=False)
        lines = [Line(line_no=str(j + 1), item=str(it), gtin=gtin[str(it)], qty=float(10 * rng.integers(2, 12)), unit_price=round(price[str(it)] * 1.35, 2))
                 for j, it in enumerate(sel)]
        co = Document(doc_type=DocType.PURCHASE_ORDER, number=f"{cid}-PO{k + 1:03d}", sender=cid, receiver=BUYER, issue_date=today,
                      requested_date=req, lines=lines)
        cust[f"{cid}_850_{co.number}.x12"] = write_x12(co, f"{cid}ISA", "BUYER", 500 + k)
    truth["items"] = {"pharma": sorted(pharma), "gtin": gtin, "price": price, "primary_supplier": {it: sup_of[it][0] for it in items}}
    return NetworkData(partners=partners, outbound_pos=pos, inbound=inbound, receipts=pd.DataFrame(receipts), customer_orders=cust,
                       epcis=write_epcis(epcis_events), truth=truth, today=today)
