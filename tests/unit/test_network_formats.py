"""GS1 identifiers, X12 / EDIFACT / EPCIS round-trips, ATP promising, rules evaluator, audit chain, rule compiler."""

from __future__ import annotations

import json
from datetime import date, datetime, timedelta

import pandas as pd
import pytest

from tsharness.governance.audit import AuditLog
from tsharness.governance.profiles import AgentProfile, autonomy_allows, compile_rule, evaluate
from tsharness.network import gs1
from tsharness.network.edi import (
    detect_format,
    parse_edifact,
    parse_epcis,
    parse_x12,
    write_edifact,
    write_epcis,
    write_x12,
)
from tsharness.network.o2c import atp_table, promise_orders
from tsharness.network.objects import DocType, Document, EpcisEvent, Line
from tsharness.network.rules import matches, render


def test_gs1_check_digits_and_urns():
    assert gs1.check_digit("0061414112345") == 2
    assert gs1.valid_gtin("00614141123452") and not gs1.valid_gtin("00614141123453")
    assert gs1.valid_sscc("106141412345678908")
    urn = gs1.sgtin_urn("00614141123452", "400")
    assert urn == "urn:epc:id:sgtin:0614141.012345.400"
    p = gs1.parse_epc(urn)
    assert p["gtin"] == "00614141123452" and p["serial"] == "400" and p["valid"]
    assert gs1.parse_epc("urn:epc:id:sscc:0614141.1234567890")["sscc"] == "106141412345678908"
    assert gs1.parse_element_string("(01)00614141123452(21)AB1(17)261231")["21"] == "AB1"
    assert gs1.yymmdd("261200") == date(2026, 12, 31)


def _docs():
    po = Document(doc_type=DocType.PURCHASE_ORDER, number="PO1", sender="BUYER", receiver="SUP1", issue_date=date(2026, 1, 5),
                  requested_date=date(2026, 1, 19), lines=[Line(line_no="1", item="A", gtin="00614141123452", vendor_item="V1", qty=120, unit_price=12.5),
                                                           Line(line_no="2", item="B", qty=48, unit_price=3.25)])
    ack = Document(doc_type=DocType.PO_ACK, number="SO1", ref_po="PO1", sender="SUP1", receiver="BUYER", issue_date=date(2026, 1, 6),
                   lines=[Line(line_no="1", item="A", qty=100, unit_price=12.5, status="changed", promised_date=date(2026, 1, 21)),
                          Line(line_no="2", item="B", qty=48, status="accepted")])
    asn = Document(doc_type=DocType.ASN, number="SH1", ref_po="PO1", sender="SUP1", receiver="BUYER", issue_date=date(2026, 1, 12),
                   ship_date=date(2026, 1, 12), delivery_date=date(2026, 1, 15),
                   lines=[Line(line_no="1", item="A", gtin="00614141123452", qty=100, ref_po="PO1", lot="L1", expiry=date(2027, 6, 30),
                               sscc="106141412345678908")])
    inv = Document(doc_type=DocType.INVOICE, number="INV1", ref_po="PO1", sender="SUP1", receiver="BUYER", issue_date=date(2026, 1, 16),
                   lines=[Line(line_no="1", item="A", qty=100, unit_price=12.9)])
    return [po, ack, asn, inv]


KEYS = ("item", "gtin", "qty", "unit_price", "status", "promised_date", "lot", "expiry", "sscc")


@pytest.mark.parametrize("writer,parser,fmt", [(write_x12, parse_x12, "x12"), (write_edifact, parse_edifact, "edifact")])
def test_edi_round_trip(writer, parser, fmt):
    for d in _docs():
        raw = writer(d, "SUP1", "BUYER", 7)
        assert detect_format(raw) == fmt
        back = parser(raw)[0]
        assert back.doc_type == d.doc_type and back.number == d.number
        assert (back.ref_po or None) == (d.ref_po if d.doc_type != DocType.PURCHASE_ORDER else None)
        for a, b in zip(d.lines, back.lines):
            for k in KEYS:
                if getattr(a, k) is not None:
                    assert getattr(b, k) == getattr(a, k), (fmt, d.doc_type, k)
        if d.doc_type == DocType.INVOICE:
            assert back.total == pytest.approx(1290.0)


def test_x12_custom_separators_and_edifact_escapes():
    po = _docs()[0]
    raw = write_x12(po, "B", "S", 1, elem="|", sub="^", term="\n")
    assert parse_x12(raw)[0].lines[0].qty == 120
    po2 = po.model_copy(update={"number": "PO+1:'x"})
    assert parse_edifact(write_edifact(po2, "B", "S"))[0].number == "PO+1:'x"


def test_epcis_round_trip():
    g = "00614141123452"
    epcs = [gs1.sgtin_urn(g, str(i)) for i in range(3)]
    evs = [EpcisEvent(event_time=datetime(2026, 1, 1), action="ADD", biz_step="commissioning", epcs=epcs, lot="L1", expiry=date(2027, 1, 1)),
           EpcisEvent(type="AggregationEvent", event_time=datetime(2026, 1, 1, 2), action="ADD", biz_step="packing",
                      parent="urn:epc:id:sscc:0614141.1234567890", child_epcs=epcs),
           EpcisEvent(event_time=datetime(2026, 1, 2), biz_step="shipping", epcs=["urn:epc:id:sscc:0614141.1234567890"],
                      source="0614141000012", destination="0614141000029", biz_transactions={"po": "PO1"})]
    back = parse_epcis(json.dumps(write_epcis(evs), default=str))
    assert [e.biz_step for e in back] == ["commissioning", "packing", "shipping"]
    assert back[0].lot == "L1" and back[0].expiry == date(2027, 1, 1)
    assert back[2].biz_transactions == {"po": "PO1"} and back[2].destination == "0614141000029"


def test_atp_lookahead_and_promising():
    s = date(2026, 1, 5)
    atp = atp_table({"A": 50}, pd.DataFrame([{"item": "A", "date": s + timedelta(days=14), "qty": 100}]),
                    pd.DataFrame([{"item": "A", "date": s + timedelta(days=21), "qty": 80}]), start=s, buckets=6)
    assert atp["atp_cumulative"].tolist() == [50, 50, 70, 70, 70, 70]  # look-ahead protects the week-3 commitment
    orders = [Document(doc_type=DocType.CUSTOMER_ORDER, number=f"C{i}", sender=f"CU{i}", issue_date=s, requested_date=s,
                       lines=[Line(line_no="1", item="A", qty=40)]) for i in (1, 2)]
    prom, after = promise_orders(orders, atp, start=s, priority={"CU2": 1})
    first = prom.iloc[0]
    assert first["order"] == "C2" and first["status"] == "confirmed"
    second = prom.iloc[1]
    assert second["promised_qty"] == 10 and second["remaining_qty"] == 20 and second["backorder_qty"] == 10
    assert after["atp_after_promising"].min() >= 0


def test_rule_conditions_and_templates():
    payload = {"type": "invoice", "value": 1200, "doc_id": "doc_1", "partners": ["SUP1"]}
    assert matches({"type": "invoice", "value": {"gt": 1000}}, payload)
    assert not matches({"value": {"lt": 1000}}, payload)
    assert matches({"partners": {"contains": "SUP1"}, "missing": {"exists": False}}, payload)
    assert render({"ids": ["{{doc_id}}"], "t": "v={{value}}"}, payload) == {"ids": ["doc_1"], "t": "v=1200"}


def test_audit_chain_detects_tampering(tmp_path):
    log = AuditLog(tmp_path / "a.jsonl")
    for i in range(5):
        log.append("agent:x", "tool.run", f"t{i}", {"i": i})
    assert log.verify()["ok"]
    lines = (tmp_path / "a.jsonl").read_text().splitlines()
    rec = json.loads(lines[2])
    rec["details"]["i"] = 99
    lines[2] = json.dumps(rec)
    (tmp_path / "a.jsonl").write_text("\n".join(lines) + "\n")
    v = AuditLog(tmp_path / "a.jsonl").verify()
    assert not v["ok"] and v["broken_at_seq"] == 3
    (tmp_path / "a.jsonl").write_text("\n".join(lines[:2] + lines[3:]) + "\n")
    assert not AuditLog(tmp_path / "a.jsonl").verify()["ok"]


@pytest.mark.parametrize("rule,tool,effect", [
    ("Never approve purchase orders above $50,000 without a manager", "approve_purchase_orders", "ask"),
    ("Do not approve POs over 100k", "approve_purchase_orders", "deny"),
    ("Never pay invoices that failed matching", "release_invoices", "deny"),
    ("Never send orders to supplier SUP3", "send_documents", "deny"),
    ("Ask before sending anything to partners", "send_documents", "ask"),
])
def test_rule_compiler(rule, tool, effect):
    g = compile_rule(rule)
    assert g is not None and g.tool == tool and g.effect == effect


def test_rule_compiler_leaves_vague_rules_prompt_only():
    assert compile_rule("Be polite to suppliers") is None


def test_profile_evaluation_and_autonomy():
    p = AgentProfile(name="x", intent="i", rules=["Escalate any order above $25k to a human"], autonomy="assisted",
                     tools=["approve_purchase_orders", "send_documents"])
    from tsharness.governance.profiles import compile_profile

    p, rep = compile_profile(p)
    assert rep[0]["enforced"]
    assert evaluate(p, "approve_purchase_orders", "write", {"decision"}, {"value": 30000})["decision"] == "ask"
    assert evaluate(p, "approve_purchase_orders", "write", {"decision"}, {"value": 3000}) is None
    assert evaluate(p, "lake_publish_gold", "write", set(), {})["decision"] == "deny"  # outside the profile
    assert autonomy_allows(p, "write", {"decision"}) is True
    assert autonomy_allows(p, "external", {"external_write"}) is None  # assisted: external needs a person
    p.autonomy = "supervised"
    assert evaluate(p, "approve_purchase_orders", "write", {"decision"}, {"value": 10})["decision"] == "ask"
