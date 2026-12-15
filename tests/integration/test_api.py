"""REST API + the single-agent web UI end to end: the demo runs in the background through the API, then every endpoint and
tool the UI draws from is exercised (plan views, cases, partner portal, approvals, audit, artifacts, chat with the
default copilot agent, the present / visualize / draw_diagram tools, uploads, static files)."""

from __future__ import annotations

import json
import time

import pytest
from fastapi.testclient import TestClient

from tsharness.interfaces.api.app import create_app


def _wait(client: TestClient, timeout: float = 600) -> dict:
    t0 = time.time()
    while time.time() - t0 < timeout:
        d = client.get("/api/demo").json()
        if d["status"] in ("done", "error"):
            return d
        time.sleep(0.5)
    raise AssertionError("demo did not finish")


@pytest.fixture
def client(make_harness):
    script = [
        {"tool_calls": [{"name": "control_tower", "arguments": {}}]},
        lambda opts: {"text": "Invoices on hold: {}.".format(
            json.loads([m for m in opts.messages if m.role == "tool"][-1].content)["execution"]["invoices_on_hold"])},
    ]
    h = make_harness(profile="default", mode="auto_approve", script=script)
    with TestClient(create_app(h)) as c:
        yield c, h


def test_api_demo_views_and_chat(client):
    c, h = client
    assert c.get("/api/health").json()["ok"] is True
    index = c.get("/")
    assert index.status_code == 200 and "Supply-chain agent" in index.text and "/static/agent.js" in index.text
    assert "/static/flow.js" in index.text and "/static/logos.js" in index.text and "arch3d" not in index.text and 'id="top-arch"' not in index.text
    assert "/static/schedules.js" in index.text and 'data-tab="schedules"' in index.text
    for f in ("plotly.min.js", "app.js", "agent.js", "style.css", "settings.js", "flow.js", "logos.js", "schedules.js", "models.js", "plugconf.js"):
        assert c.get(f"/static/{f}").status_code == 200, f

    # views need a run first
    assert c.get("/api/view/plan").status_code == 409

    r = c.post("/api/demo", json={"dataset": "synthetic", "horizon": 6})
    assert r.status_code == 200
    assert c.post("/api/demo", json={"dataset": "synthetic"}).status_code == 409  # one at a time
    d = _wait(c)
    assert d["status"] == "done", d.get("error")
    steps = {s["step"]: s["status"] for s in d["steps"]}
    assert all(steps.get(s) == "ok" for s in ("data", "plan", "partners", "documents", "scorecards", "drafts", "promises", "disruption", "tower")), steps

    o = c.get("/api/overview").json()
    assert o["last_run"]["kpis"]["dq_score_after"] >= o["last_run"]["kpis"]["dq_score_before"]
    assert o["network"]["partners"] >= 7 and o["tools"] > 50

    plan = c.get("/api/view/plan").json()
    assert plan["leaderboard"]["leaderboard_all_windows"] and plan["dq"]["before"]["issues"]
    assert plan["reconciliation"]["coherence_after"]["coherent"] is True
    series = c.get("/api/view/series").json()
    uid = series[0]["unique_id"]
    one = c.get(f"/api/view/series/{uid}").json()
    assert one["history"] and len(one["forecast"]) == 6 and one["policy"]["unique_id"] == uid
    rec = c.get("/api/view/reconcile", params={"node": "Total"}).json()
    assert rec["series"] and rec["history"] and "Total" in rec["levels"]
    inv = c.get("/api/view/inventory").json()
    assert inv["rows"] and inv["summary"]["status_counts"]

    net = c.get("/api/view/network").json()
    assert any(m["decision"] == "hold" for m in net["matches"]) and net["drafts"]
    cases = c.get("/api/cases").json()
    shared = [x for x in cases["cases"] if x["partner_visible"]]
    assert shared
    cs = shared[0]
    view = c.post(f"/api/partners/{cs['partner']}/cases/{cs['id']}/messages", json={"text": "Credit note sent for the difference."}).json()
    assert any(m["text"].startswith("Credit note") for v in view for m in v["messages"])
    assert c.post(f"/api/partners/NOPE/cases/{cs['id']}/messages", json={"text": "x"}).status_code == 403

    exc = c.get("/api/exceptions").json()
    assert exc["items"]
    first = exc["items"][0]["id"]
    assert c.post(f"/api/exceptions/{first}", json={"action": "ack", "note": "looking"}).json()["status"] == "acknowledged"

    # tools through the API use the same pipeline (UI reads are tagged 'ui' and kept out of the activity feed)
    t = c.post("/api/tools/control_tower", json={}, headers={"x-tsh-agent": "ui"}).json()
    assert not t["is_error"] and t["summary"]["execution"]["invoices_on_hold"] >= 1
    assert c.post("/api/tools/no_such_tool", json={}).status_code == 404

    audit = c.get("/api/audit").json()
    assert audit["verify"]["ok"] and audit["records"]

    arts = c.get("/api/artifacts").json()
    fc = next(a for a in arts if a["kind"] == "forecast")
    a = c.get(f"/api/artifacts/{fc['handle']}").json()
    assert a["lineage"]["parents"] and "preview_csv" in a["preview"]
    assert c.get(f"/api/artifacts/{fc['handle']}/download").text.startswith("unique_id") or "ds" in c.get(f"/api/artifacts/{fc['handle']}/download").text[:200]

    # chat: the scripted model calls control_tower, then answers with a number taken from the tool result.
    # New conversations go to the copilot (one agent for everything) and take their title from the first message.
    s = c.post("/api/sessions", json={}).json()
    assert s["agent"] == "copilot"
    c.post(f"/api/sessions/{s['id']}/messages", json={"text": "how many invoices are on hold?"})
    t0 = time.time()
    while time.time() - t0 < 60:
        ev = c.get(f"/api/sessions/{s['id']}").json()["events"]
        if any(e["type"] == "turn_end" for e in ev):
            break
        time.sleep(0.3)
    types = [e["type"] for e in ev]
    assert "tool_result" in types, types
    final = [e for e in ev if e["type"] == "assistant_message" and e["data"].get("text")][-1]["data"]["text"]
    assert final.startswith("Invoices on hold:")
    assert c.get(f"/api/sessions/{s['id']}").json()["meta"]["title"] == "how many invoices are on hold?"

    # what the chat draws: every present view, a chart and a diagram, all computed by tools
    def tool(tool_name, /, **args):
        r = c.post(f"/api/tools/{tool_name}", json=args, headers={"x-tsh-agent": "ui"}).json()
        assert not r["is_error"], (tool_name, args, r["summary"])
        return r["summary"]

    ps = tool("present", view="plan_summary")
    assert ps["dq_score_after"] >= ps["dq_score_before"] and ps["inventory"]["status_counts"]
    f = tool("present", view="forecast")
    assert f["series"] and len(f["forecast"]) == 6 and f["policy"]["status"]
    for view in ("model_leaderboard", "data_quality", "reconciliation", "inventory", "service_level", "exceptions", "invoices",
                 "purchase_orders", "suppliers", "cases", "customer_orders"):
        out = tool("present", view=view)
        assert out["view"] == view and out["caption"]
    assert tool("present", view="invoices", status="hold")["invoices"][0]["decision"] == "hold"
    ch = tool("visualize", source="plan:dataset", chart="line", x="ds", y="y", color="region", title="Weekly demand by region")
    assert ch["view"] == "chart" and ch["rows"] > 0 and {"ds", "y", "region"} <= set(ch["data"][0])
    assert len({r["region"] for r in ch["data"]}) <= 8
    bar = tool("visualize", source="plan:policy", chart="hbar", x="status", y="recommended_order", agg="sum", title="Orders by status")
    assert sum(r["recommended_order"] for r in bar["data"]) == pytest.approx(o["last_run"]["kpis"]["inventory"]["total_recommended_order_units"], rel=1e-6)
    one = c.post("/api/tools/visualize", json={"source": "plan:policy", "chart": "hbar", "x": "status", "y": "recommended_order", "agg": "sum",
                                               "filter": {"status": bar["data"][0]["status"]}, "title": "One status"}).json()
    assert one["is_error"] and "one-bar chart" in json.dumps(one)  # a single bar says nothing: the agent is told to state the number
    tb = tool("visualize", source="plan:policy", chart="table", x="status", y="safety_stock", title="Safety stock by status")
    assert len(tb["data"]) == len({r["status"] for r in tb["data"]}) <= 4
    raw = tool("visualize", source="plan:policy", chart="table", x="unique_id", y=["status", "safety_stock"], agg=None, title="Raw")
    assert raw["rows"] == len(raw["data"]) and "status" in raw["data"][0]
    # 3D: a surface is one height per (x, color) cell, summed like the 2D charts; scatter3d keeps three numeric axes per row
    sf = tool("visualize", source="plan:dataset", chart="surface", x="ds", y="y", color="region", title="Demand by week and region")
    cells = {(r["ds"], r["region"]) for r in sf["data"]}
    assert sf["chart"] == "surface" and len(cells) == len(sf["data"]) == sf["rows"]
    assert sum(r["y"] for r in sf["data"]) == pytest.approx(sum(r["y"] for r in ch["data"]), rel=1e-6)
    s3 = tool("visualize", source="plan:policy", chart="scatter3d", x="mu_d", y=["sigma_d", "safety_stock"], color="status", agg=None, title="Policy in 3D")
    assert s3["rows"] == len(s3["data"]) > 0 and {"mu_d", "sigma_d", "safety_stock", "status"} <= set(s3["data"][0])
    for bad_args in ({"chart": "surface", "x": "ds", "y": "y"}, {"chart": "scatter3d", "x": "mu_d", "y": "sigma_d", "agg": None}):
        r = c.post("/api/tools/visualize", json={"source": "plan:policy" if bad_args["chart"] == "scatter3d" else "plan:dataset", "title": "x", **bad_args}).json()
        assert r["is_error"], bad_args
    dg = tool("draw_diagram", title="Flow", nodes=[{"id": "s", "label": "Supplier", "kind": "partner"}, {"id": "u", "label": "Us"}],
              edges=[{"from": "s", "to": "u", "label": "ASN"}])
    assert dg["view"] == "diagram" and dg["edges"][0]["label"] == "ASN"
    bad = c.post("/api/tools/draw_diagram", json={"title": "x", "nodes": [{"id": "a", "label": "A"}], "edges": [{"from": "a", "to": "zz"}]}).json()
    assert bad["is_error"]

    # a bare what-if runs on the current plan: its baseline is the plan's own numbers
    sc = tool("run_scenario", name="all +10%", levers=[{"type": "demand_shock", "value": 0.10}])
    k = o["last_run"]["kpis"]
    assert sc["baseline"].startswith("current plan")
    assert sc["comparison"]["recommended_order_units"]["baseline"] == pytest.approx(k["inventory"]["total_recommended_order_units"], rel=1e-6)
    assert sc["comparison"]["demand_units"]["baseline"] == pytest.approx(k["forecast_total"], abs=0.2)
    assert sc["comparison"]["demand_units"]["scenario"] > sc["comparison"]["demand_units"]["baseline"]

    # uploads land in the project home and the agent can list them with their columns
    up = c.post("/api/upload", params={"name": "my sales.csv"}, content=b"sku,date,units\nA,2024-01-05,3\n",
                headers={"content-type": "application/octet-stream"}).json()
    assert up["name"] == "my_sales.csv" and up["columns"] == ["sku", "date", "units"]
    ds = tool("list_datasets")
    assert any(u["name"] == "my_sales.csv" and u["columns"] == ["sku", "date", "units"] for u in ds["uploads"])

    # approvals endpoint shape (auto_approve here: history only)
    ap = c.get("/api/approvals").json()
    assert ap["mode"] == "auto_approve" and isinstance(ap["pending"], list)

    # the last run survives a restart of the app (UI state is persisted)
    assert (h.home / "last_run.json").exists()
    assert "Current plan" in h.ctx.agents.system_prompt(h.ctx.agents.get("orchestrator"))
