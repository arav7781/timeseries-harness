"""build_report: one Markdown report per planning run, every number traced to its artifact handle."""

from __future__ import annotations

import pandas as pd

from tsharness.tools.report_tools import render_report


def test_report_sections_tables_and_lineage(make_harness):
    h = make_harness(profile="default", mode="auto_approve")
    store = h.ctx.artifacts
    lb = store.put_frame(pd.DataFrame({"model": ["ensemble", "seasonal_naive"], "mase": [0.71, 1.0]}), kind="leaderboard", description="backtest leaderboard").id
    summary = {"forecast_total": 125793.4, "dq_score_before": 0.81, "dq_score_after": 0.97, "horizon": {"h": 8, "start": "2016-05-01", "end": "2016-06-19"},
               "inventory": {"total_safety_stock_units": 4210, "status_counts": {"ok": 90, "reorder": 10}},
               "exceptions": {"total": 3}}
    md = render_report("Planning run pb_1", summary, {"leaderboard_handle": lb, "forecast_handle": "fc_missing"}, store)
    assert md.startswith("# Planning run pb_1") and "125,793" in md and "| ensemble | 0.71 |" in md
    assert "status counts: reorder" in md and "## Exceptions for planners" in md
    assert f"| leaderboard | {lb} | leaderboard |" in md and "| forecast | fc_missing | missing |" in md

    res = h.ctx.tools.get("build_report")
    assert res.risk.value == "compute"
