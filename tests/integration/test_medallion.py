"""Medallion lakehouse end-to-end on local Delta Lake: bronze (idempotent) → silver (quarantine, structural fixes,
restatements, time-travel diff) → forecast from silver → gold (per-run snapshots, idempotent re-publish)."""

from __future__ import annotations

import json

import pandas as pd

from tsharness.datasets.synthetic import generate_retail


async def _call(harness, tool_name, /, **args):
    res = await harness.ctx.tools.invoke(tool_name, args)
    assert not res.is_error, f"{tool_name} failed: {json.dumps(res.summary, default=str)[:800]}"
    return res.summary


async def test_medallion_bronze_silver_gold(make_harness, tmp_path):
    data = generate_retail(seed=3, n_weeks=120)
    paths = data.save(tmp_path / "src")
    hx = make_harness(profile="default", mode="auto_approve")
    await hx.start()

    # ---- bronze: land the extract; landing it again is a no-op
    b1 = await _call(hx, "lake_ingest_bronze", source=paths["sales"], table="sales")
    assert b1["status"] == "ingested" and b1["rows"] == len(data.sales)
    again = await _call(hx, "lake_ingest_bronze", source=paths["sales"], table="sales")
    assert again["status"] == "already_ingested"
    master = await _call(hx, "load_table", source=paths["items"])

    silver_args = dict(bronze_table="sales", id_cols=["region", "store", "sku"], time_col="date", target_col="units",
                       freq="W-SUN", exog=["price", "promo"], master_handle=master["handle"],
                       roles={"price": "price", "promo": "promo", "on_hand": "on_hand", "uom": "uom"})
    s1 = await _call(hx, "lake_build_silver", **silver_args)
    assert s1["status"] == "built" and s1["rows_quarantined"] == 0
    fixes = {f["action"] for f in s1["structural_fixes"]}
    assert {"align_periods", "convert_uom", "stitch_supersession"} <= fixes
    assert s1["duplicates_resolved_latest_wins"] >= len(data.issues.get("duplicates", [])) if isinstance(data.issues.get("duplicates"), list) else s1["duplicates_resolved_latest_wins"] > 0
    assert (await _call(hx, "lake_build_silver", **silver_args))["status"] == "up_to_date"

    # ---- a second extract restates history and carries two broken rows
    nxt = data.sales.copy()
    restate = nxt["sku"].eq("SKU-01") & nxt["store"].eq("N1") & nxt["date"].between(nxt["date"].min(), nxt["date"].min() + pd.Timedelta(weeks=4))
    nxt.loc[restate, "units"] = nxt.loc[restate, "units"] + 7
    bad = nxt.head(2).copy()
    bad["date"] = ["not-a-date", "2024-13-45"]
    bad2 = nxt.head(1).copy()
    bad2["sku"] = None
    nxt = pd.concat([nxt.astype({"date": str}), bad, bad2.astype({"date": str})], ignore_index=True)
    p2 = tmp_path / "extract2.csv"
    nxt.to_csv(p2, index=False)
    b2 = await _call(hx, "lake_ingest_bronze", source=str(p2), table="sales")
    assert b2["status"] == "ingested"
    s2 = await _call(hx, "lake_build_silver", **silver_args)
    assert s2["rows_quarantined"] == 3
    assert set(s2["quarantine_reasons"]) >= {"unparseable_date", "missing_sku"}
    assert s2["rows_restated"] >= int(restate.sum())

    hist = await _call(hx, "lake_history", layer="silver", table="sales")
    versions = sorted(h["version"] for h in hist["delta_history"])
    diff = await _call(hx, "lake_diff", layer="silver", table="sales", from_version=versions[0])
    assert diff["changed"] >= int(restate.sum())

    # ---- forecast straight from silver (spec travels with the table)
    ds = await _call(hx, "load_dataset", source="lake:silver/sales")
    assert ds["spec"]["hierarchy"] == ["region", "store", "sku"] and ds["series"] >= 30
    old = await _call(hx, "load_dataset", source=f"lake:silver/sales@{versions[0]}")
    assert old["handle"] != ds["handle"]
    dq = await _call(hx, "dq_check", handle=ds["handle"])
    fx = await _call(hx, "dq_autofix", handle=ds["handle"], issues_handle=dq["issues_handle"])
    bt = await _call(hx, "backtest_models", handle=fx["handle"], h=4, n_windows=2, models=["SeasonalNaive", "AutoETS", "TSB"])
    fc = await _call(hx, "forecast", handle=fx["handle"], h=4, leaderboard_handle=bt["leaderboard_handle"])
    rc = await _call(hx, "reconcile_forecast", dataset_handle=fx["handle"], forecast_handle=fc["forecast_handle"])
    pol = await _call(hx, "compute_inventory_policy", dataset_handle=fx["handle"], forecast_handle=rc["reconciled_handle"],
                      master_handle=master["handle"])

    # ---- gold: snapshot per run; re-publishing the same run replaces it
    g = await _call(hx, "lake_publish_gold", run_id="run_test", forecast_handle=rc["reconciled_handle"],
                    policy_handle=pol["policy_handle"], leaderboard_handle=bt["leaderboard_handle"], issues_handle=dq["issues_handle"])
    tables = {t["table"].split("/")[-1]: t["rows"] for t in g["tables"]}
    assert {"demand_forecast", "inventory_policy", "forecast_accuracy", "dq_scorecard", "exceptions"} <= set(tables)
    await _call(hx, "lake_publish_gold", run_id="run_test", forecast_handle=rc["reconciled_handle"])
    await _call(hx, "lake_publish_gold", run_id="run_next", forecast_handle=rc["reconciled_handle"])
    gf = hx.ctx.lakehouse.read("gold", "demand_forecast")
    assert gf.groupby("run_id").size().to_dict() == {"run_next": tables["demand_forecast"], "run_test": tables["demand_forecast"]}
    levels = set(gf["level"])
    assert {"Total", "region", "store", "sku"} <= levels

    ov = await _call(hx, "lake_overview")
    names = {layer: {t["name"] for t in v["tables"]} for layer, v in ov["layers"].items()}
    assert "sales" in names["bronze"] and {"sales", "sales_quarantine"} <= names["silver"] and "demand_forecast" in names["gold"]
    q = await _call(hx, "query_connection", connection="lakehouse",
                    query="SELECT run_id, count(*) AS n FROM gold_demand_forecast GROUP BY 1 ORDER BY 1")
    assert q["rows"] == 2
    await hx.stop()
