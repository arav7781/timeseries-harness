"""End-to-end through the harness tool pipeline (no LLM): load → DQ → fix → backtest → forecast → reconcile →
inventory → simulate → exceptions → scenario → cold start."""

from __future__ import annotations

import json

import pytest

from tsharness.datasets.synthetic import generate_retail


@pytest.fixture(scope="module")
def data_dir(tmp_path_factory):
    d = tmp_path_factory.mktemp("retail")
    data = generate_retail(seed=7, n_weeks=130)
    data.save(d)
    return d, data


async def _call(harness, tool_name, /, **args):
    res = await harness.ctx.tools.invoke(tool_name, args)
    assert not res.is_error, f"{tool_name} failed: {json.dumps(res.summary, default=str)[:800]}"
    return res.summary


async def test_full_supply_chain_pipeline(make_harness, data_dir):
    d, data = data_dir
    hx = make_harness(profile="default", mode="auto_approve")
    await hx.start()

    ds = await _call(hx, "load_dataset", source=str(d / "retail_sales.parquet"), id_cols=["region", "store", "sku"], time_col="date",
                     target_col="units", freq="W-SUN", exog=["price", "promo"],
                     roles={"price": "price", "promo": "promo", "on_hand": "on_hand", "uom": "uom"})
    master = await _call(hx, "load_table", source=str(d / "items.csv"))
    assert ds["series"] >= 30

    dq = await _call(hx, "dq_check", handle=ds["handle"], master_handle=master["handle"])
    codes = {i["code"] for i in dq["issues"]}
    for expected in ("time.duplicates", "units.uom_mismatch", "lifecycle.supersession", "time.gaps", "values.negative",
                     "demand.stockout_censored"):
        assert expected in codes, f"{expected} not detected: {sorted(codes)}"

    fixed = await _call(hx, "dq_autofix", handle=ds["handle"], issues_handle=dq["issues_handle"], master_handle=master["handle"])
    dq2 = await _call(hx, "dq_check", handle=fixed["handle"], master_handle=master["handle"])
    assert dq2["scorecard"]["score"] > dq["scorecard"]["score"]

    cls = await _call(hx, "classify_demand", handle=fixed["handle"])
    assert sum(cls["classes"].values()) >= 30 if isinstance(next(iter(cls["classes"].values())), int) else cls["classes"]

    bt = await _call(hx, "backtest_models", handle=fixed["handle"], h=8, n_windows=2)
    assert bt["ensemble_vs_baseline"]["ensemble_mase"] is not None

    fc = await _call(hx, "forecast", handle=fixed["handle"], h=8, leaderboard_handle=bt["leaderboard_handle"])
    assert fc["h"] == 8 and fc["total_forecast"] > 0

    rec = await _call(hx, "reconcile_forecast", dataset_handle=fixed["handle"], forecast_handle=fc["forecast_handle"],
                      method="mint_shrink")
    assert rec["coherence_after"]["coherent"] is True
    assert rec["coherence_after"]["max_abs_gap"] < 1e-6

    pol = await _call(hx, "compute_inventory_policy", dataset_handle=fixed["handle"], forecast_handle=rec["reconciled_handle"],
                      master_handle=master["handle"], service_level=0.95)
    assert pol["series"] >= 30 and pol["total_safety_stock_units"] > 0

    sim = await _call(hx, "simulate_service_level", policy_handle=pol["policy_handle"], periods=200, reps=60, max_series=10)
    assert abs(sim["mean_achieved_cycle_service_level"] - 0.95) < 0.03

    an = await _call(hx, "detect_anomalies", handle=fixed["handle"])
    mon = await _call(hx, "monitor_forecasts", backtest_handle=bt["backtest_handle"])
    scan = await _call(hx, "scan_exceptions", policy_handle=pol["policy_handle"], monitor_handle=mon["monitor_handle"],
                       anomalies_handle=an["anomalies_handle"], issues_handle=dq2["issues_handle"])
    assert scan["queue"]["total"] >= 1
    lst = await _call(hx, "list_exceptions", status="active")
    first = lst["items"][0]["id"]
    upd = await _call(hx, "update_exception", id=first, action="acknowledge", note="looking into it")
    assert upd["status"] == "acknowledged"
    # re-scan deduplicates instead of creating new items
    scan2 = await _call(hx, "scan_exceptions", policy_handle=pol["policy_handle"])
    assert scan2["new"] == 0

    sc = await _call(hx, "run_scenario", dataset_handle=fixed["handle"], forecast_handle=fc["forecast_handle"], name="North +5% price",
                     levers=[{"type": "price_change", "value": 0.05, "filter": {"region": ["North"]}},
                             {"type": "lead_time", "value": 2}], master_handle=master["handle"])
    assert sc["comparison"]["demand_units"]["delta"] < 0          # price up → demand down
    assert sc["comparison"]["safety_stock_units"]["delta"] > 0    # longer lead time → more safety stock

    cs = await _call(hx, "coldstart_forecast", dataset_handle=fixed["handle"], master_handle=master["handle"], new_item="SKU-99",
                     attributes={"category": "Snacks", "brand": "BrandA", "base_price": 6.0}, h=8)
    assert cs["total"] > 0 and len(cs["analogs"]) >= 1

    cmp = await _call(hx, "compare_reconciliation", dataset_handle=fixed["handle"], h=8,
                      methods=["bottom_up", "top_down_ahp", "mint_shrink", "ols"])
    assert {r["method"] for r in cmp["results"]} >= {"bottom_up", "mint_shrink"}
    await hx.stop()
