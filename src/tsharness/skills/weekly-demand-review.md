---
name: weekly-demand-review
description: The weekly S&OP demand review — refresh data, forecast, reconcile, set orders, raise exceptions, publish.
---
# Weekly demand review
1. Refresh data: lakehouse `lake_ingest_bronze` → `lake_build_silver`, or `load_dataset` for files.
2. `dq_check` → `dq_autofix` (report score before/after and items for review).
3. `backtest_models` (h = planning horizon, 3 windows) → `forecast` (reuse leaderboard_handle).
4. `reconcile_forecast` (mint_shrink) — report the incoherence that was removed (gap before → 0 after).
5. `compute_inventory_policy` with item master + positions → `simulate_service_level`.
6. `detect_anomalies`, `monitor_forecasts` → `scan_exceptions`.
7. Ask approval, then `lake_publish_gold` with the run's handles.
Summarise: total demand next 4 weeks vs last 4 weeks, accuracy vs baseline, top 5 stock-out risks with order
quantities, exceptions by kind.
