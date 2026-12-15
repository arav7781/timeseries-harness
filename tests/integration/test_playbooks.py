"""Playbooks run the same tools in a fixed order without an LLM: weekly_forecast and medallion_refresh."""

from __future__ import annotations

import json

from tsharness.datasets.synthetic import generate_retail


async def test_weekly_forecast_and_medallion_playbooks(make_harness, tmp_path):
    data = generate_retail(seed=11, n_weeks=120)
    paths = data.save(tmp_path / "src")
    hx = make_harness(profile="default", mode="auto_approve")
    await hx.start()
    events: list[dict] = []
    hx.ctx.events.on("playbook/step", lambda p: events.append(p))

    lst = await hx.ctx.tools.invoke("list_playbooks", {})
    assert {p["name"] for p in lst.summary["playbooks"]} >= {"weekly_forecast", "medallion_refresh"}

    params = dict(source=paths["sales"], id_cols=["region", "store", "sku"], time_col="date", target_col="units", freq="W-SUN",
                  exog=["price", "promo"], roles={"price": "price", "promo": "promo", "on_hand": "on_hand", "uom": "uom"},
                  master_source=paths["items"], h=8, n_windows=2)
    res = await hx.ctx.tools.invoke("run_playbook", {"name": "weekly-forecast", "params": params})
    out = res.summary
    assert not res.is_error, json.dumps(out, default=str)[:1500]
    r = out["result"]
    assert r["dq_score_after"] > r["dq_score_before"]
    assert r["coherence_gap_after"] is not None and r["coherence_gap_after"] < 1e-6
    assert r["inventory"]["total_safety_stock_units"] > 0
    assert r["exceptions"]["total"] >= 1
    tools_run = [s["tool"] for s in out["steps"]]
    assert tools_run[:4] == ["load_dataset", "load_table", "dq_check", "dq_autofix"]
    assert "compute_inventory_policy" in tools_run and "scan_exceptions" in tools_run
    assert all(s["status"] == "ok" for s in out["steps"]), [(s["tool"], s["status"]) for s in out["steps"] if s["status"] != "ok"]
    assert tools_run[-1] == "build_report" and r["report_handle"]
    report = hx.ctx.artifacts.get_text(r["report_handle"])
    assert report.startswith("# Planning run") and "## Headline" in report and "## Where each number comes from" in report
    assert any(e["status"] == "running" for e in events) and any(e["status"] == "ok" for e in events)

    # a step failure stops the run and is reported, not raised
    bad = await hx.ctx.playbooks.run("weekly_forecast", {"dataset_handle": "ds_doesnotexist", "h": 4})
    assert bad["status"] == "failed" and "dq_check" in bad["error"]

    # medallion: raw extract -> bronze -> silver -> plan on silver -> gold
    mr = await hx.ctx.playbooks.run("medallion_refresh", {**{k: v for k, v in params.items() if k != "master_source"},
                                                           "master_source": paths["items"], "run_id": "run_pb"})
    assert mr["status"] == "ok", mr["error"]
    m = mr["result"]
    assert m["bronze"]["status"] == "ingested" and m["silver"]["status"] == "built"
    assert m["gold"]["run_id"] == "run_pb"
    assert {t["table"].split("/")[-1].split(".")[-1] for t in m["gold"]["tables"]} >= {"demand_forecast", "inventory_policy"}
    await hx.stop()
