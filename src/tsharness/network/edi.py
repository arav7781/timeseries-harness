"""EDI parsers and writers: ANSI X12 (850, 855, 856, 810, 846) and UN/EDIFACT (ORDERS, ORDRSP, DESADV, INVOIC),
plus GS1 EPCIS 2.0 JSON. Inbound documents map to canonical :mod:`objects`; writers produce outbound documents
(e.g. an 850 for an approved PO, an 855 acknowledging a customer order).

Delimiters are read from the envelope (X12 ISA / EDIFACT UNA), so non-default separators work. Unknown segments
are kept in ``extra.unmapped`` rather than silently dropped.
"""

from __future__ import annotations

import json
from datetime import date, datetime
from typing import Any

from tsharness.network.gs1 import parse_epc, yymmdd
from tsharness.network.objects import DocType, Document, EpcisEvent, Line


class EdiError(ValueError):
    pass


def _d(s: str | None) -> date | None:
    """EDI dates: CCYYMMDD (X12 / EDIFACT 102), YYMMDD, CCYYMMDDHHMM (EDIFACT 203) or ISO."""
    if not s:
        return None
    s = s.strip()
    try:
        if len(s) >= 10 and s[4] == "-":
            return date.fromisoformat(s[:10])
        if s.isdigit() and len(s) in (8, 12, 14):
            return datetime.strptime(s[:8], "%Y%m%d").date()
        if s.isdigit() and len(s) == 6:
            return datetime.strptime(s, "%y%m%d").date()
    except ValueError:
        return None
    return None


def _f(s: str | None) -> float | None:
    try:
        return float(s) if s not in (None, "") else None
    except ValueError:
        return None


def detect_format(text: str) -> str:
    t = text.lstrip()
    if t.startswith("ISA"):
        return "x12"
    if t.startswith("UNA") or t.startswith("UNB") or t.startswith("UNH"):
        return "edifact"
    if t.startswith("{") or t.startswith("["):
        try:
            obj = json.loads(t)
        except json.JSONDecodeError:
            return "unknown"
        if isinstance(obj, dict) and (obj.get("type") == "EPCISDocument" or "epcisBody" in obj):
            return "epcis"
        return "json"
    return "csv" if "," in t.splitlines()[0] else "unknown"


# =====================================================================================================================
# X12
# =====================================================================================================================
X12_TYPES = {"850": DocType.PURCHASE_ORDER, "855": DocType.PO_ACK, "856": DocType.ASN, "810": DocType.INVOICE,
             "846": DocType.INVENTORY_ADVICE}
ACK_STATUS = {"IA": "accepted", "AC": "accepted", "IR": "rejected", "R2": "rejected", "IB": "backordered",
              "IC": "changed", "IQ": "changed", "DR": "changed", "IP": "changed"}
_ID_QUALS = {"BP": "item", "IN": "item", "SK": "item", "VP": "vendor_item", "VN": "vendor_item", "UP": "gtin",
             "UK": "gtin", "EN": "gtin", "N4": "ndc"}


def split_x12(text: str) -> tuple[list[list[str]], str, str]:
    t = text.strip()
    if not t.startswith("ISA") or len(t) < 106:
        raise EdiError("X12 interchange must start with a 106-character ISA segment")
    elem, sub, term = t[3], t[104], t[105]
    if term not in "\r\n":
        t = t.replace("\r", "").replace("\n", "")
    segs = [s.strip() for s in t.split(term) if s.strip()]
    return [s.split(elem) for s in segs], elem, sub


def _ids(elems: list[str], start: int) -> dict[str, str]:
    """Product id qualifier/value pairs (PO1/IT1/LIN)."""
    out: dict[str, str] = {}
    for i in range(start, len(elems) - 1, 2):
        q, v = elems[i], elems[i + 1]
        if q in _ID_QUALS and v:
            out.setdefault(_ID_QUALS[q], v)
    return out


def parse_x12(text: str, resolve_partner: Any = None) -> list[Document]:
    """Parse an X12 interchange into canonical documents (one per ST/SE transaction set)."""
    segs, _, sub = split_x12(text)
    isa = segs[0]
    sender_id, receiver_id = isa[6].strip(), isa[8].strip()
    rp = resolve_partner or (lambda x: x)
    docs: list[Document] = []
    cur: list[list[str]] | None = None
    for s in segs[1:]:
        tag = s[0]
        if tag == "ST":
            cur = [s]
        elif tag == "SE" and cur is not None:
            cur.append(s)
            docs.append(_x12_txn(cur, rp(sender_id), rp(receiver_id), sub))
            cur = None
        elif cur is not None:
            cur.append(s)
    if not docs:
        raise EdiError("no ST/SE transaction sets found")
    return docs


def _g(s: list[str], i: int) -> str:
    return s[i].strip() if len(s) > i else ""


def _x12_txn(segs: list[list[str]], sender: str, receiver: str, sub: str) -> Document:
    code = segs[0][1]
    if code not in X12_TYPES:
        raise EdiError(f"unsupported X12 transaction set {code}")
    dt = X12_TYPES[code]
    hdr: dict[str, Any] = {"doc_type": dt, "sender": sender, "receiver": receiver, "source_format": f"x12-{code}"}
    lines: list[Line] = []
    unmapped: list[str] = []
    cur: Line | None = None
    po_for_hl: str | None = None
    sscc_for_hl: str | None = None
    parties: dict[str, str] = {}
    for s in segs[1:-1]:
        tag = s[0]
        if tag == "BEG":  # 850
            hdr.update(number=_g(s, 3), issue_date=_d(_g(s, 5)))
        elif tag == "BAK":  # 855
            hdr.update(number=_g(s, 8) or _g(s, 3), ref_po=_g(s, 3), issue_date=_d(_g(s, 4)), extra={"ack_type": _g(s, 2)})
        elif tag == "BSN":  # 856
            hdr.update(number=_g(s, 2), issue_date=_d(_g(s, 3)))
        elif tag == "BIG":  # 810
            hdr.update(issue_date=_d(_g(s, 1)), number=_g(s, 2), ref_po=_g(s, 4) or None)
        elif tag == "BIA":  # 846
            hdr.update(number=_g(s, 3), issue_date=_d(_g(s, 4)))
        elif tag == "CUR":
            hdr["currency"] = _g(s, 2) or "USD"
        elif tag == "DTM":
            q, v = _g(s, 1), _d(_g(s, 2))
            if q in ("002", "010", "074") and cur is None:
                hdr["requested_date"] = v
            elif q == "011":
                hdr["ship_date"] = v
            elif q in ("017", "067"):
                hdr["delivery_date"] = v
            elif q in ("036", "208") and cur is not None:
                cur.expiry = v
            elif q in ("002", "067", "068") and cur is not None:
                cur.promised_date = v
        elif tag == "N1":
            parties[_g(s, 1)] = _g(s, 4) or _g(s, 2)
        elif tag == "PRF":  # 856 order level
            po_for_hl = _g(s, 1)
            hdr.setdefault("ref_po", po_for_hl)
        elif tag == "MAN":
            sscc_for_hl = _g(s, 2)
        elif tag == "HL" and _g(s, 3) == "O":
            po_for_hl, sscc_for_hl = None, None
        elif tag in ("PO1", "IT1"):
            ids = _ids(s, 6)
            cur = Line(line_no=_g(s, 1) or str(len(lines) + 1), qty=_f(_g(s, 2)) or 0.0, uom=_g(s, 3) or "EA",
                       unit_price=_f(_g(s, 4)), item=ids.get("item"), gtin=ids.get("gtin"), vendor_item=ids.get("vendor_item"),
                       ref_po=hdr.get("ref_po") if dt != DocType.PURCHASE_ORDER else None)
            lines.append(cur)
        elif tag == "LIN":  # 856 / 846 item level
            ids = _ids(s, 2)
            cur = Line(line_no=_g(s, 1) or str(len(lines) + 1), item=ids.get("item"), gtin=ids.get("gtin"),
                       vendor_item=ids.get("vendor_item"), ref_po=po_for_hl, sscc=sscc_for_hl)
            lines.append(cur)
        elif tag == "SN1" and cur is not None:
            cur.qty, cur.uom = _f(_g(s, 2)) or 0.0, _g(s, 3) or cur.uom
        elif tag == "QTY" and cur is not None:  # 846 quantities: 33 available, 17 on hand
            if _g(s, 1) in ("33", "17", "QH") or cur.qty == 0:
                cur.qty, cur.uom = _f(_g(s, 2)) or 0.0, _g(s, 3) or cur.uom
        elif tag == "ACK" and cur is not None:  # 855 line status
            cur.status = ACK_STATUS.get(_g(s, 1), _g(s, 1).lower())
            if _g(s, 2):
                cur.qty = _f(_g(s, 2)) or 0.0
            if _g(s, 4) in ("067", "068", "002") and _g(s, 5):
                cur.promised_date = _d(_g(s, 5))
        elif tag == "REF" and cur is not None and _g(s, 1) == "LT":
            cur.lot = _g(s, 2)
        elif tag == "REF" and cur is not None and _g(s, 1) == "SE":
            cur.serials.append(_g(s, 2))
        elif tag == "TDS":
            v = _f(_g(s, 1))
            hdr["total"] = round(v / 100.0, 2) if v is not None else None  # implied 2 decimals
        elif tag in ("CTT", "HL", "TD5", "TD1", "REF", "PID", "SAC", "ITD", "N3", "N4", "PER", "FOB", "TD3", "CAD"):
            continue
        else:
            unmapped.append(tag)
    if parties:
        hdr.setdefault("extra", {})["parties"] = parties
    if unmapped:
        hdr.setdefault("extra", {})["unmapped"] = sorted(set(unmapped))
    if dt == DocType.PO_ACK:
        for ln in lines:
            ln.status = ln.status or "accepted"
    return Document(**hdr, lines=lines)


def write_x12(doc: Document, sender_id: str, receiver_id: str, control: int = 1, *, elem: str = "*", sub: str = ">",
              term: str = "~") -> str:
    """Serialize a canonical document as an X12 interchange (ISA/GS/ST ... SE/GE/IEA)."""
    code = {v: k for k, v in X12_TYPES.items()}.get(doc.doc_type if doc.doc_type != DocType.CUSTOMER_ORDER else DocType.PURCHASE_ORDER)
    if code is None:
        raise EdiError(f"no X12 mapping for {doc.doc_type}")
    gs_code = {"850": "PO", "855": "PR", "856": "SH", "810": "IN", "846": "IB"}[code]
    now = datetime.now()
    ds = lambda d: d.strftime("%Y%m%d") if d else ""  # noqa: E731
    body: list[list[str]] = [["ST", code, f"{control:04d}"]]
    if code == "850":
        body.append(["BEG", "00", "SA", doc.number, "", ds(doc.issue_date)])
        body.append(["CUR", "BY", doc.currency])
        if doc.requested_date:
            body.append(["DTM", "002", ds(doc.requested_date)])
    elif code == "855":
        ack = "AC" if any(ln.status not in (None, "accepted") for ln in doc.lines) else "AD"
        body.append(["BAK", "00", ack, doc.ref_po or doc.number, ds(doc.issue_date), "", "", "", doc.number])
    elif code == "856":
        body.append(["BSN", "00", doc.number, ds(doc.issue_date), "1200"])
        body.append(["HL", "1", "", "S"])
        if doc.ship_date:
            body.append(["DTM", "011", ds(doc.ship_date)])
        if doc.delivery_date:
            body.append(["DTM", "017", ds(doc.delivery_date)])
    elif code == "810":
        body.append(["BIG", ds(doc.issue_date), doc.number, "", doc.ref_po or ""])
        body.append(["CUR", "SE", doc.currency])
    elif code == "846":
        body.append(["BIA", "00", "MM", doc.number, ds(doc.issue_date)])
    hl = 1
    last_po: str | None = None
    for ln in doc.lines:
        ids: list[str] = []
        if ln.item:
            ids += ["BP", ln.item]
        if ln.vendor_item:
            ids += ["VP", ln.vendor_item]
        if ln.gtin:
            ids += ["UK", ln.gtin]
        price = "" if ln.unit_price is None else f"{ln.unit_price:.4f}".rstrip("0").rstrip(".")
        qty = f"{ln.qty:g}"
        if code in ("850", "855"):
            body.append(["PO1", ln.line_no, qty, ln.uom, price, "", *ids])
            if code == "855":
                st = {"accepted": "IA", "rejected": "IR", "backordered": "IB", "changed": "IC"}.get(ln.status or "accepted", "IA")
                body.append(["ACK", st, qty, ln.uom, "068" if ln.promised_date else "", ds(ln.promised_date)])
        elif code == "810":
            body.append(["IT1", ln.line_no, qty, ln.uom, price, "", *ids])
        elif code == "856":
            if ln.ref_po and ln.ref_po != last_po:
                hl += 1
                body.append(["HL", str(hl), "1", "O"])
                body.append(["PRF", ln.ref_po])
                last_po = ln.ref_po
            if ln.sscc:
                hl += 1
                body.append(["HL", str(hl), str(hl - 1), "P"])
                body.append(["MAN", "GM", ln.sscc])
            hl += 1
            body.append(["HL", str(hl), str(hl - 1), "I"])
            body.append(["LIN", ln.line_no, *ids])
            body.append(["SN1", "", qty, ln.uom])
            if ln.lot:
                body.append(["REF", "LT", ln.lot])
            if ln.expiry:
                body.append(["DTM", "036", ds(ln.expiry)])
            for sn in ln.serials:
                body.append(["REF", "SE", sn])
        elif code == "846":
            body.append(["LIN", ln.line_no, *ids])
            body.append(["QTY", "33", qty, ln.uom])
    if code == "810":
        body.append(["TDS", str(int(round(doc.value * 100)))])
    if code in ("850", "855", "810"):
        body.append(["CTT", str(len(doc.lines))])
    body.append(["SE", str(len(body) + 1), f"{control:04d}"])
    isa = ["ISA", "00", " " * 10, "00", " " * 10, "ZZ", sender_id.ljust(15)[:15], "ZZ", receiver_id.ljust(15)[:15],
           now.strftime("%y%m%d"), now.strftime("%H%M"), "U", "00401", f"{control:09d}", "0", "P", sub]
    gs = ["GS", gs_code, sender_id, receiver_id, now.strftime("%Y%m%d"), now.strftime("%H%M"), str(control), "X", "004010"]
    tail = [["GE", "1", str(control)], ["IEA", "1", f"{control:09d}"]]
    return "\n".join(elem.join(s) + term for s in [isa, gs, *body, *tail]) + "\n"


# =====================================================================================================================
# EDIFACT
# =====================================================================================================================
EDIFACT_TYPES = {"ORDERS": DocType.PURCHASE_ORDER, "ORDRSP": DocType.PO_ACK, "DESADV": DocType.ASN, "INVOIC": DocType.INVOICE,
                 "INVRPT": DocType.INVENTORY_ADVICE}
_LIN_ACTION = {"5": "accepted", "3": "changed", "7": "rejected", "1": "accepted"}


def split_edifact(text: str) -> list[list[list[str]]]:
    t = text.strip()
    comp, elem, _dec, rel, term = ":", "+", ".", "?", "'"
    if t.startswith("UNA"):
        comp, elem, _dec, rel, _, term = t[3], t[4], t[5], t[6], t[7], t[8]  # decimal mark: _ef accepts both
        t = t[9:]
    segs: list[str] = []
    buf, esc = [], False
    for ch in t:
        if esc:
            buf.append("\x00" + ch)
            esc = False
        elif ch == rel:
            esc = True
        elif ch == term:
            segs.append("".join(buf).strip())
            buf = []
        else:
            buf.append(ch)
    if "".join(buf).strip():
        segs.append("".join(buf).strip())

    parsed = []
    for s in segs:
        s = s.replace("\n", "").replace("\r", "")
        if not s:
            continue
        # protect escaped chars while splitting elements, then components
        elems = _split_keep_escapes(s, elem)
        parsed.append([[c.replace("\x00", "") for c in _split_keep_escapes(e, comp)] for e in elems])
    return parsed


def _split_keep_escapes(s: str, sep: str) -> list[str]:
    out, cur, i = [], [], 0
    while i < len(s):
        if s[i] == "\x00" and i + 1 < len(s):
            cur.append("\x00" + s[i + 1])
            i += 2
            continue
        if s[i] == sep:
            out.append("".join(cur))
            cur = []
        else:
            cur.append(s[i])
        i += 1
    out.append("".join(cur))
    return out


def _e(seg: list[list[str]], i: int, j: int = 0) -> str:
    return seg[i][j].strip() if len(seg) > i and len(seg[i]) > j else ""


def _ef(s: str) -> float | None:
    return _f(s.replace(",", ".")) if s else None


def _edi_date(v: str, fmt: str) -> date | None:
    if not v:
        return None
    if fmt in ("102", ""):
        return _d(v[:8])
    if fmt == "203":
        return _d(v[:8])
    return _d(v)


def parse_edifact(text: str, resolve_partner: Any = None) -> list[Document]:
    segs = split_edifact(text)
    rp = resolve_partner or (lambda x: x)
    sender = receiver = ""
    docs: list[Document] = []
    cur: list[list[list[str]]] | None = None
    for s in segs:
        tag = s[0][0]
        if tag == "UNB":
            sender, receiver = _e(s, 2), _e(s, 3)
        elif tag == "UNH":
            cur = [s]
        elif tag == "UNT" and cur is not None:
            docs.append(_edifact_msg(cur, rp(sender), rp(receiver)))
            cur = None
        elif cur is not None:
            cur.append(s)
    if not docs:
        raise EdiError("no UNH/UNT messages found")
    return docs


def _edifact_msg(segs: list[list[list[str]]], sender: str, receiver: str) -> Document:
    mtype = _e(segs[0], 2, 0)
    if mtype not in EDIFACT_TYPES:
        raise EdiError(f"unsupported EDIFACT message {mtype}")
    dt = EDIFACT_TYPES[mtype]
    hdr: dict[str, Any] = {"doc_type": dt, "sender": sender, "receiver": receiver, "source_format": f"edifact-{mtype}"}
    lines: list[Line] = []
    cur: Line | None = None
    parties: dict[str, str] = {}
    sscc: str | None = None
    unmapped: list[str] = []
    for s in segs[1:]:
        tag = s[0][0]
        if tag == "BGM":
            hdr["number"] = _e(s, 2)
        elif tag == "DTM":
            q, v, fmt = _e(s, 1, 0), _e(s, 1, 1), _e(s, 1, 2)
            d = _edi_date(v, fmt)
            if cur is not None and q in ("36", "361"):
                cur.expiry = d
            elif cur is not None and q in ("2", "69", "64"):
                cur.promised_date = d
            elif q == "137":
                hdr["issue_date"] = d
            elif q in ("2", "64", "63"):
                hdr["requested_date"] = d
            elif q == "11":
                hdr["ship_date"] = d
            elif q in ("17", "132"):
                hdr["delivery_date"] = d
        elif tag == "RFF" and _e(s, 1, 0) == "ON":
            if cur is not None and dt == DocType.ASN:
                cur.ref_po = _e(s, 1, 1)
            hdr.setdefault("ref_po", _e(s, 1, 1))
        elif tag == "NAD":
            parties[_e(s, 1)] = _e(s, 2, 0)
        elif tag == "CUX":
            hdr["currency"] = _e(s, 1, 1) or "USD"
        elif tag == "GIN" and _e(s, 1) == "BJ":
            sscc = _e(s, 2, 0)
        elif tag == "GIN" and _e(s, 1) == "BN" and cur is not None:
            cur.serials.extend(c for e in s[2:] for c in e[:1] if c)
        elif tag == "GIN" and _e(s, 1) == "BX" and cur is not None:
            cur.lot = _e(s, 2, 0)
        elif tag == "LIN":
            code, qual = _e(s, 3, 0), _e(s, 3, 1)
            cur = Line(line_no=_e(s, 1) or str(len(lines) + 1), gtin=code if qual in ("SRV", "EN", "UP") else None,
                       status=_LIN_ACTION.get(_e(s, 2)) if dt == DocType.PO_ACK else None,
                       ref_po=hdr.get("ref_po") if dt in (DocType.PO_ACK, DocType.INVOICE, DocType.ASN) else None, sscc=sscc)
            if qual not in ("SRV", "EN", "UP") and code:
                cur.item = code
            lines.append(cur)
        elif tag == "PIA" and cur is not None:
            for comp in s[2:]:
                code, qual = (comp + ["", ""])[:2]
                if qual in ("SA",):
                    cur.vendor_item = code
                elif qual in ("IN", "BP"):
                    cur.item = code
                elif qual == "BB":
                    cur.lot = code
        elif tag == "IMD" and cur is not None:
            cur.description = _e(s, 3, 3) or None
        elif tag == "QTY" and cur is not None:
            q, v = _e(s, 1, 0), _ef(_e(s, 1, 1))
            if q in ("21", "12", "47", "113", "145", "1") or cur.qty == 0:
                cur.qty = v or 0.0
                cur.uom = {"PCE": "EA", "EA": "EA"}.get(_e(s, 1, 2), _e(s, 1, 2) or "EA")
        elif tag == "PRI" and cur is not None:
            cur.unit_price = _ef(_e(s, 1, 1))
        elif tag == "MOA" and _e(s, 1, 0) in ("77", "86", "39", "9"):
            hdr["total"] = _ef(_e(s, 1, 1))
        elif tag in ("UNS", "CNT", "CPS", "PAC", "LOC", "TDT", "FTX", "TAX", "PAT", "ALC", "CTA", "COM", "MEA", "PCI"):
            continue
        else:
            unmapped.append(tag)
    if dt == DocType.PO_ACK:
        hdr["ref_po"] = hdr.get("ref_po") or hdr.get("number")
        for ln in lines:
            ln.status = ln.status or "accepted"
            ln.ref_po = ln.ref_po or hdr["ref_po"]
    if parties:
        hdr.setdefault("extra", {})["parties"] = parties
        hdr["sender"] = hdr["sender"] or parties.get("SU") or parties.get("BY", "")
    if unmapped:
        hdr.setdefault("extra", {})["unmapped"] = sorted(set(unmapped))
    return Document(**hdr, lines=lines)


def write_edifact(doc: Document, sender_id: str, receiver_id: str, control: int = 1) -> str:
    mtype = {v: k for k, v in EDIFACT_TYPES.items()}.get(doc.doc_type if doc.doc_type != DocType.CUSTOMER_ORDER else DocType.PURCHASE_ORDER)
    if mtype is None:
        raise EdiError(f"no EDIFACT mapping for {doc.doc_type}")
    bgm = {"ORDERS": "220", "ORDRSP": "231", "DESADV": "351", "INVOIC": "380", "INVRPT": "35"}[mtype]
    esc = lambda v: str(v).replace("?", "??").replace("+", "?+").replace(":", "?:").replace("'", "?'")  # noqa: E731
    ds = lambda d: d.strftime("%Y%m%d") if d else ""  # noqa: E731
    now = datetime.now()
    segs: list[str] = [f"UNH+{control}+{mtype}:D:96A:UN", f"BGM+{bgm}+{esc(doc.number)}+9", f"DTM+137:{ds(doc.issue_date or now.date())}:102"]
    if doc.requested_date:
        segs.append(f"DTM+2:{ds(doc.requested_date)}:102")
    if doc.ship_date:
        segs.append(f"DTM+11:{ds(doc.ship_date)}:102")
    if doc.delivery_date:
        segs.append(f"DTM+17:{ds(doc.delivery_date)}:102")
    if doc.ref_po and mtype != "ORDERS":
        segs.append(f"RFF+ON:{esc(doc.ref_po)}")
    segs.append(f"NAD+BY+{esc(doc.receiver if mtype != 'ORDERS' else doc.sender)}::9")
    segs.append(f"NAD+SU+{esc(doc.sender if mtype != 'ORDERS' else doc.receiver)}::9")
    segs.append(f"CUX+2:{doc.currency}:9")
    qcode = {"ORDERS": "21", "ORDRSP": "113", "DESADV": "12", "INVOIC": "47", "INVRPT": "145"}[mtype]
    for ln in doc.lines:
        action = {"accepted": "5", "changed": "3", "rejected": "7", "backordered": "3"}.get(ln.status or "", "") if mtype == "ORDRSP" else ""
        if mtype == "DESADV" and ln.sscc:
            segs.append(f"GIN+BJ+{ln.sscc}")
        segs.append(f"LIN+{ln.line_no}+{action}+{esc(ln.gtin)}:SRV" if ln.gtin else f"LIN+{ln.line_no}+{action}+{esc(ln.item or '')}:IN")
        pia = [f"{esc(ln.item)}:IN"] if ln.item and ln.gtin else []
        if ln.vendor_item:
            pia.append(f"{esc(ln.vendor_item)}:SA")
        if pia:
            segs.append("PIA+1+" + "+".join(pia))
        segs.append(f"QTY+{qcode}:{ln.qty:g}:{'PCE' if ln.uom == 'EA' else ln.uom}")
        if ln.promised_date:
            segs.append(f"DTM+2:{ds(ln.promised_date)}:102")
        if ln.unit_price is not None:
            segs.append(f"PRI+AAA:{ln.unit_price:g}")
        if mtype == "DESADV" and ln.ref_po:
            segs.append(f"RFF+ON:{esc(ln.ref_po)}")
        if ln.lot:
            segs.append(f"GIN+BX+{esc(ln.lot)}")
        if ln.expiry:
            segs.append(f"DTM+36:{ds(ln.expiry)}:102")
        if ln.serials:
            segs.extend(f"GIN+BN+{esc(sn)}" for sn in ln.serials)
    segs.append("UNS+S")
    if mtype == "INVOIC":
        segs.append(f"MOA+86:{doc.value:.2f}")
    segs.append(f"CNT+2:{len(doc.lines)}")
    segs.append(f"UNT+{len(segs) + 1}+{control}")
    unb = f"UNB+UNOC:3+{sender_id}:14+{receiver_id}:14+{now.strftime('%y%m%d')}:{now.strftime('%H%M')}+{control}"
    return "UNA:+.? '" + "'\n".join([unb, *segs, f"UNZ+1+{control}"]) + "'\n"


# =====================================================================================================================
# EPCIS 2.0 JSON
# =====================================================================================================================
def _short(v: str | None) -> str | None:
    if not v:
        return v
    for p in ("urn:epcglobal:cbv:bizstep:", "urn:epcglobal:cbv:disp:", "https://ref.gs1.org/cbv/BizStep-", "https://ref.gs1.org/cbv/Disp-"):
        if v.startswith(p):
            return v[len(p):]
    return v


def parse_epcis(doc: dict[str, Any] | str) -> list[EpcisEvent]:
    obj = json.loads(doc) if isinstance(doc, str) else doc
    body = obj.get("epcisBody") or {}
    events = body.get("eventList") or obj.get("eventList") or ([obj] if obj.get("type", "").endswith("Event") else [])
    out: list[EpcisEvent] = []
    for e in events:
        bt = {}
        for t in e.get("bizTransactionList") or []:
            v = t.get("bizTransaction", "")
            bt[_short(t.get("type", "po")).split("-")[-1].split(":")[-1]] = v.rsplit(":", 1)[-1] if v.startswith("urn:") else v.rsplit("/", 1)[-1]
        ilmd = e.get("ilmd") or {}
        lot = next((v for k, v in ilmd.items() if k.lower().endswith("lotnumber")), None)
        exp = next((v for k, v in ilmd.items() if k.lower().endswith("itemexpirationdate")), None)
        src = next((s.get("source") for s in e.get("sourceList") or [] if "owning" in s.get("type", "")), None)
        dst = next((s.get("destination") for s in e.get("destinationList") or [] if "owning" in s.get("type", "")), None)
        epcs = list(e.get("epcList") or [])
        if e.get("type") == "TransformationEvent":
            epcs = list(e.get("outputEPCList") or [])
        out.append(EpcisEvent(
            event_id=e.get("eventID", "") or "", type=e.get("type", "ObjectEvent"), event_time=e["eventTime"],
            action=e.get("action", "OBSERVE"), biz_step=_short(e.get("bizStep")), disposition=_short(e.get("disposition")),
            epcs=epcs, parent=e.get("parentID"), child_epcs=list(e.get("childEPCs") or []),
            read_point=(e.get("readPoint") or {}).get("id"), biz_location=(e.get("bizLocation") or {}).get("id"),
            source=_gln_of(src), destination=_gln_of(dst), biz_transactions=bt, lot=lot,
            expiry=_d(str(exp)) if exp else None))
    return out


def _gln_of(v: str | None) -> str | None:
    if not v:
        return None
    p = parse_epc(v)
    return p.get("gln") or v


def write_epcis(events: list[EpcisEvent]) -> dict[str, Any]:
    def one(e: EpcisEvent) -> dict[str, Any]:
        d: dict[str, Any] = {"type": e.type, "eventTime": e.event_time.isoformat(), "eventTimeZoneOffset": "+00:00",
                             "eventID": e.event_id, "action": e.action}
        if e.type == "AggregationEvent":
            d["parentID"] = e.parent
            d["childEPCs"] = e.child_epcs
        else:
            d["epcList"] = e.epcs
        if e.biz_step:
            d["bizStep"] = e.biz_step
        if e.disposition:
            d["disposition"] = e.disposition
        if e.read_point:
            d["readPoint"] = {"id": e.read_point}
        if e.biz_location:
            d["bizLocation"] = {"id": e.biz_location}
        if e.biz_transactions:
            d["bizTransactionList"] = [{"type": k, "bizTransaction": f"urn:epcglobal:cbv:bt:{e.source or 'x'}:{v}"}
                                       for k, v in e.biz_transactions.items()]
        if e.source:
            d["sourceList"] = [{"type": "owning_party", "source": f"urn:epc:id:pgln:{e.source[:7]}.{e.source[7:12]}"}]
        if e.destination:
            d["destinationList"] = [{"type": "owning_party", "destination": f"urn:epc:id:pgln:{e.destination[:7]}.{e.destination[7:12]}"}]
        if e.lot or e.expiry:
            d["ilmd"] = {k: v for k, v in (("cbvmda:lotNumber", e.lot), ("cbvmda:itemExpirationDate", str(e.expiry) if e.expiry else None)) if v}
        return d

    return {"@context": ["https://ref.gs1.org/standards/epcis/epcis-context.jsonld"], "type": "EPCISDocument",
            "schemaVersion": "2.0", "creationDate": datetime.now().isoformat(), "epcisBody": {"eventList": [one(e) for e in events]}}


def parse_any(text: str, resolve_partner: Any = None) -> tuple[str, list[Document], list[EpcisEvent]]:
    fmt = detect_format(text)
    if fmt == "x12":
        return fmt, parse_x12(text, resolve_partner), []
    if fmt == "edifact":
        return fmt, parse_edifact(text, resolve_partner), []
    if fmt == "epcis":
        return fmt, [], parse_epcis(text)
    if fmt == "json":
        obj = json.loads(text)
        items = obj if isinstance(obj, list) else [obj]
        return fmt, [Document.model_validate(o) for o in items], []
    raise EdiError(f"unrecognised document format ({fmt}); expected X12, EDIFACT, EPCIS JSON or canonical JSON")


__all__ = ["parse_x12", "write_x12", "parse_edifact", "write_edifact", "parse_epcis", "write_epcis", "parse_any",
           "detect_format", "EdiError", "yymmdd"]
