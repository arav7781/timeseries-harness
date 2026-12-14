"""Execution layer end to end through the harness (no LLM): plan → partners → B2B documents in X12 / EDIFACT / EPCIS
→ automation rules (3-way match, re-match on receipt, serialization) → scorecards feeding planning → PO drafting
netted against open supply → a profiled agent bound by guardrails and autonomy → order promising → disruption →
control tower, audit chain, knowledge search and model routing."""

from __future__ import annotations

import json
from pathlib import Path

import pandas as pd
import pytest

from tsharness.datasets.network import generate_network
from tsharness.datasets.synthetic import generate_retail


async def _call(hx, tool_name, /, agent="playbook", ok=True, **args):
    res = await hx.ctx.tools.invoke(tool_name, args, agent=agent)
    if ok:
        assert not res.is_error, f"{tool_name} failed: {json.dumps(res.summary, default=str)[:800]}"
    return res


@pytest.fixture
async def planned(make_harness, tmp_path):
    data = generate_retail(seed=11, n_weeks=120)
    paths = data.save(tmp_path / "src")
    hx = make_harness(profile="default", mode="auto_approve")
    await hx.start()
    pb = await hx.ctx.playbooks.run("weekly_forecast", dict(
        source=paths["sales"], id_cols=["region", "store", "sku"], time_col="date", target_col="units", freq="W-SUN",
        exog=["price", "promo"], roles={"price": "price", "promo": "promo", "on_hand": "on_hand", "uom": "uom"},
        master_source=paths["items"], h=8, n_windows=2, report=False))
    assert pb["status"] == "ok", pb["error"]
    r = pb["result"]
    start = pd.to_datetime(hx.ctx.artifacts.get_frame(r["forecast_handle"])["ds"]).min().date()
    net = generate_network(sorted(data.sales["sku"].unique()), sorted(data.sales["store"].unique()), today=start, seed=3)
    files = net.save(tmp_path / "net")
    yield hx, r, start, net, files


async def test_network_end_to_end(planned, tmp_path):
    hx, r, start, net, files = planned
    await _call(hx, "register_partner", source=files["partners"])
    formats = {}
    for src in (files["purchase_orders"], files["inbound"], files["receipts"], files["epcis"], files["customer_orders"]):
        res = await _call(hx, "ingest_documents", source=src)
        assert not res.summary["errors"] and not res.summary["unresolved_identifiers"], res.summary
        formats.update(res.summary["formats"])
    assert {"x12", "edifact", "epcis", "csv", "json"} <= set(formats)
    await hx.ctx.events.drain()

    # ---- automation rules matched every invoice and re-matched on receipt; holds equal the injected problems -----
    matches = hx.ctx.network.matches
    assert len(matches) == len(hx.ctx.network.store.find("invoice"))
    holds = {m["invoice"]: {f["code"] for f in m["findings"] if f["severity"] == "error"} for m in matches.values() if m["decision"] == "hold"}
    assert set(net.truth["price_mismatch_invoices"]) <= {k for k, v in holds.items() if "price_mismatch" in v}
    assert set(net.truth["duplicate_invoices"]) <= {k for k, v in holds.items() if "duplicate_invoice" in v}
    assert not any(m["decision"] == "awaiting_receipt" for m in matches.values())  # every receipt arrived → re-matched
    cases = hx.ctx.network.work.list("active")
    assert {c.type for c in cases} >= {"invoice_hold", "suspect_product"}
    hold_case = next(c for c in cases if c.type == "invoice_hold")
    partner_view = (await _call(hx, "list_cases", partner=hold_case.partner, partner_view=True)).summary["cases"]
    assert partner_view and all(m["visibility"] == "partner" for c in partner_view for m in c["messages"])
    suspect = [c for c in cases if c.type == "suspect_product"]
    assert any(c.assignee == "user:quality" for c in suspect)  # default rule assigned them

    # ---- serialization: every injected defect found ------------------------------------------------------------
    ver = (await _call(hx, "verify_serialization", recalled_lots=net.truth["recalled_lots"], open_cases=False)).summary
    for kind, units in net.truth["serial"].items():
        if kind == "recalled_lot":
            assert ver["by_kind"].get("recalled", 0) > 0
        else:
            assert ver["by_kind"].get(kind, 0) >= len(units), (kind, ver["by_kind"])

    # ---- supplier scorecards → measured lead times into the item master → policy ---------------------------------
    sc = (await _call(hx, "partner_scorecards", master_handle=r["master_handle"])).summary
    by = {s["partner"]: s for s in sc["scorecards"]}
    assert by["SUP2"]["lead_time_vs_contract"] > 3 and by["SUP2"]["otif"] < by["SUP1"]["otif"]
    assert sc["items_updated"] >= 6
    pol2 = (await _call(hx, "compute_inventory_policy", dataset_handle=r["clean_dataset_handle"], forecast_handle=r["forecast_handle"],
                        master_handle=sc["master_handle"])).summary
    assert pol2["total_safety_stock_units"] > 0

    # ---- PO drafting nets open supply; a profiled agent works under guardrails ----------------------------------
    dr = (await _call(hx, "draft_purchase_orders", policy_handle=r["policy_handle"], forecast_handle=r["forecast_handle"],
                      issue_date=str(start))).summary
    assert dr["drafts"] > 0 and dr["open_supply_netted_units"] > 0
    clean = [p for p in dr["pos"] if p["decision"] == "approve"]
    assert clean, dr["pos"]
    approvals = hx.ctx.approvals

    ok = await _call(hx, "approve_purchase_orders", agent="po-approver", doc_ids=[clean[0]["doc_id"]])
    assert ok.summary["approved"] and approvals.history[-1].decided_by == "decider:autonomy"  # assisted: auto within limits

    big = clean[1]["doc_id"]
    hx.ctx.network.store.get(big).lines[0].qty *= 200  # now above the $25k escalation rule
    seen = []
    approvals.set_handler(lambda req: (seen.append(req), False)[1])  # a person rejects
    res = await _call(hx, "approve_purchase_orders", agent="po-approver", ok=False, doc_ids=[big])
    assert res.is_error and res.summary["error"] == "APPROVAL_REJECTED"
    assert seen and seen[-1].requires_human and "25,000" in seen[-1].reason

    seen.clear()
    approvals.set_handler(lambda req: (seen.append(req), True)[1])  # a person approves sending
    sent = await _call(hx, "send_documents", agent="po-approver", doc_ids=[clean[0]["doc_id"]])
    out = Path(sent.summary["sent"][0]["file"])
    assert out.exists() and seen and seen[-1].requires_human
    raw = out.read_text()
    assert raw.startswith("ISA") or raw.startswith("UNA")

    bad = [p for p in dr["pos"] if p["decision"] == "needs_review"]
    blocked = await _call(hx, "lake_publish_gold", agent="po-approver", ok=False, run_id="x")
    assert blocked.summary["error"] == "GUARDRAIL_BLOCKED"  # outside the profile's tools
    trust = hx.ctx.governance.trust.report(hx.ctx.governance.profiles["po-approver"])
    assert trust["auto_executed"] >= 1 and trust["human_rejected"] == 1 and trust["human_approved"] >= 1
    assert trust["guardrail_escalated"] >= 1
    if bad:
        await _call(hx, "validate_purchase_orders", doc_ids=[bad[0]["doc_id"]], open_cases=True)

    # ---- order-to-cash and disruption ----------------------------------------------------------------------------
    pr = (await _call(hx, "promise_orders", policy_handle=r["policy_handle"], start=str(start))).summary
    assert pr["orders"] == 8 and pr["lines"] > 0 and len(pr["draft_acks"]) == 8
    dis = (await _call(hx, "assess_disruption", disruption={"type": "supplier_outage", "partner": "SUP1", "start": str(start),
                                                            "end": str(start + pd.Timedelta(weeks=6))},
                       forecast_handle=r["forecast_handle"], policy_handle=r["policy_handle"], master_handle=r["master_handle"])).summary
    assert dis["open_supply_lines_affected"] > 0
    if dis["series_impacted"]:
        assert dis["plan"] and dis["case_id"]
        assert dis["plan_recovers_units"] + dis["residual_short_units"] == pytest.approx(dis["extra_short_units"], abs=1.0)

    # ---- control tower, audit, knowledge, routing -----------------------------------------------------------------
    ct = (await _call(hx, "control_tower")).summary
    assert ct["execution"]["invoices_on_hold"] == len(holds) and ct["agents"]
    au = (await _call(hx, "audit_trail", actor="agent:po-approver")).summary
    assert au["verify"]["ok"] and any(rec["action"].startswith("guard.") for rec in au["records"])
    kb = (await _call(hx, "search_knowledge", query="what do we do with suspect product that was never commissioned")).summary
    assert "Suspect" in kb["results"][0]["title"]
    routes = (await _call(hx, "list_model_routes")).summary
    assert routes["resolved"]["reasoning"] == "scripted"  # gateway keys absent in tests → falls back down the chain
    await hx.stop()
