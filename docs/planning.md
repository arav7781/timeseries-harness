# Planning and forecasting

This page describes the planning steps in the order a weekly run takes them: data, data quality, forecasting,
reconciliation, inventory, scenarios and exceptions. Each step is a tool (listed in [Tools](tools.md)). The agent calls
the tools as needed, and a playbook runs them in a fixed order.

## The data model

Time series are stored in long format, one row per series and period:

| Column | Meaning |
|---|---|
| `unique_id` | The series key, built from your key columns (for example `state`, `store`, `item`) |
| `ds` | The period date |
| `y` | The quantity: units sold, shipped or ordered |
| Covariates | Optional: price, promotion flags, events, on-hand inventory |

`load_dataset` maps your columns to this schema and records the mapping. Your key columns also define the hierarchy used
for reconciliation, for example item → store → state → total. Reference tables, such as an item master with lead times,
costs, MOQ and pack sizes, or inventory positions, are loaded as-is with `load_table`.

Every transformation writes a new artifact, which records its parents and parameters. The input is never modified.

## Data quality

`dq_check` runs every registered check and returns a scorecard. Each issue has a code, a severity, the series it affects,
an evidence handle and a suggested fix.

| Family | What it catches |
|---|---|
| Schema | Missing required columns, unparseable timestamps, schema drift against the previous snapshot, data-contract violations |
| Time | Duplicate (series, period) rows, gaps, misaligned periods, mixed grains, future dates, a partial last period |
| Values | Missing quantities, negative quantities (returns), extreme outliers, stuck feeds (the same value for many periods) |
| Censoring | Zero sales caused by zero inventory, so lost sales do not pull the forecast down |
| Units and currency | Mixed units of measure within a series (eaches and cases), mixed currencies, non-positive or extreme prices |
| Lifecycle | New items, short histories, discontinued items, SKU supersession (old → new item), intermittent demand |
| Master data | Series missing from the master, a child with two parents, duplicate master records |
| Freshness | Data older than the freshness SLA, late-arriving series, restated history |
| Drift | Demand distribution shift (PSI and KS tests), spikes outside the promotion calendar |

`dq_list_checks` lists every check and fix. The fix tools work as follows.

- **`dq_autofix`:** applies every safe, recommended fix in a safe order, producing one new dataset version and a fix log.
- **`dq_fix`:** applies a single fix.
- **`dq_drop`:** removes series or rows. It is tagged `destructive`, so it asks for approval.

## Demand classification

`classify_demand` sorts every series by two measures: the average demand interval (ADI) and the squared coefficient
of variation (CV²).

| Class | Pattern | Model families |
|---|---|---|
| Smooth | Regular demand, low variation | Exponential smoothing, Theta, MSTL, GBM |
| Erratic | Regular demand, high variation | Exponential smoothing, Theta, GBM |
| Intermittent | Many zero periods, steady sizes | Croston, ADIDA, IMAPA, TSB |
| Lumpy | Many zero periods, variable sizes | Croston, ADIDA, IMAPA, TSB |
| Short | Too little history | Naive, window average, or cold start |
| Inactive | No recent demand | — |

## Forecasting

| Model | Family | Used for | Default |
|---|---|---|---|
| GBM | Machine learning | Smooth, erratic | Yes. Global gradient-boosted trees over all series, with lags, rolling means, calendar and price or promotion drivers. Uses LightGBM if installed, otherwise scikit-learn. |
| AutoETS | Statistical | Smooth, erratic | Yes |
| AutoTheta | Statistical | Smooth, erratic | Yes |
| MSTL | Statistical | Smooth | Yes. Strong for long yearly seasonality. |
| AutoARIMA | Statistical | Smooth, erratic | No: slow with weekly seasonality. Turn it on in the forecasting plugin's settings. |
| CrostonOptimized, ADIDA, IMAPA, TSB | Intermittent demand | Intermittent, lumpy | Yes |
| Naive, SeasonalNaive, WindowAverage | Benchmarks | Every class has at least one | Yes |
| Chronos-2 | Foundation model | Experimental | Only with the `foundation` extra |

The forecast is built in three steps.

1. **Backtest.** `backtest_models` runs a rolling-origin backtest of the candidate models for each demand class. The
   default horizon is 12 periods over 3 windows. It reports MASE, RMSSE, WAPE, bias, quantile loss and interval
   coverage, and builds a leaderboard against the naive benchmarks.
2. **Ensemble.** `forecast` combines the best models for each series:
   - `weighted` (the default) weights the top 3 models by accuracy;
   - `median` takes the median of the top models;
   - `best` uses the single best model.

   The weights are fitted on the earlier backtest windows and scored on the last one, so the reported accuracy is out
   of sample.
3. **Intervals.** The q10, q50 and q90 quantiles are calibrated with the backtest errors (split conformal), and the
   backtest reports how often the actuals fell inside the interval.

When the agent picks a model, it must cite the leaderboard it chose from.

## Reconciliation

Forecasts made separately at each level do not add up: the store forecasts do not sum to the state forecast.
`reconcile_forecast` makes them coherent (each parent equals the sum of its children). It reports the gaps before and
after.

| Method | How it works |
|---|---|
| `bottom_up` | Forecast the lowest level and add up |
| `top_down_ahp`, `top_down_pha`, `top_down_fp` | Forecast the total and split it, by historical proportions or by the base forecasts |
| `middle_out` | Forecast a middle level, add up above it and split below it |
| `ols`, `wls_struct`, `wls_var` | Minimum trace with identity, structural or variance weights |
| `mint_cov`, `mint_shrink` | Minimum trace with the full or shrunk error covariance. `mint_shrink` is the default. |

`compare_reconciliation` scores every method on a holdout at each level, so you can choose the method that is most
accurate where it matters. For example, the store and item level drives replenishment, and the total drives S&OP.

## Inventory policy

`compute_inventory_policy` turns the probabilistic forecast into decisions for each series.

- **Safety stock:** covers both demand uncertainty and lead-time variability, for a cycle service level or a fill-rate
  target. The default is a 95% cycle service level.
- **Policy levels:** reorder point, order-up-to level and economic order quantity.
- **Recommended order:** the quantity to order now, rounded to the MOQ and pack size from the item master.
- **Coverage and risk:** weeks of cover, the projected stockout date, and a status of `ok`, `reorder_now`,
  `stockout_risk` or `overstock`.

`simulate_service_level` then checks the policy with a Monte Carlo simulation of demand and lead times. It reports the
achieved service level and fill rate against the target.

The defaults (service level, service type, review period, holding rate) are in the `tools.inventory` plugin settings.

## Scenarios and cold start

- **`run_scenario`:** changes demand, prices, promotions, lead times or the service level. It reruns the inventory
  policy and compares the scenario with the baseline on demand, revenue, safety stock, orders and stockout risk. Price
  elasticity and promotion lift are estimated from history.
- **`estimate_price_elasticity`:** estimates the own-price elasticity of each item with a log-log regression.
- **`coldstart_forecast`:** forecasts a new item from similar existing items, chosen by attribute similarity. Their
  launch curves are weighted by similarity, and the spread across them gives the interval.

## Exceptions

`detect_anomalies` finds spikes, dips, level shifts and trend breaks, and leaves out promotion weeks. `monitor_forecasts`
tracks each series against limits; the defaults are in the `exceptions` plugin settings:

- **Tracking signal (persistent bias):** limit 4.0.
- **WAPE:** limit 0.5.
- **Bias** and **interval coverage** are reported too.

`scan_exceptions` turns these results into one prioritised, de-duplicated work queue. Each exception has a severity,
an evidence handle and a suggested action. You can acknowledge, resolve or assign exceptions in the UI or with
`update_exception`.

## Playbooks

A playbook runs the same tools in a fixed order, without a language model:

```bash
tsh run weekly-forecast -p source=data/sales.parquet -p 'id_cols=["store","item"]' -p time_col=week -p target_col=units
tsh run medallion-refresh -p source=raw/sales_extract.csv -p 'id_cols=["state","store","item"]'
```

**`weekly_forecast`** runs these steps in order:

```
load_dataset → dq_check → dq_autofix → classify_demand → backtest_models → forecast → reconcile_forecast
  → compute_inventory_policy → simulate_service_level → detect_anomalies → monitor_forecasts → scan_exceptions
  → lake_publish_gold (optional) → build_report
```

Its parameters:

| Parameter | Default | Meaning |
|---|---|---|
| `source` | — | A file, a cloud URI, a Delta folder, `connector:<name>` or `lake:<layer>/<table>[@version]` |
| `id_cols`, `time_col`, `target_col` | Detected | Column mapping |
| `freq` | Detected | The period, such as `W` or `D` |
| `exog` | — | Covariate columns |
| `master_source`, `positions_source` | — | Item master and inventory positions |
| `h` | 12 | Forecast horizon in periods |
| `n_windows` | 3 | Backtest windows |
| `service_level` | 0.95 | Target service level |
| `reconcile_method` | `mint_shrink` | See [Reconciliation](#reconciliation) |
| `publish_gold` | `false` | Publish to the gold layer; this asks for approval, or pass `--yes` |

**`medallion_refresh`** lands a raw extract in bronze, builds silver, runs `weekly_forecast` on silver and publishes
gold.

Both playbooks end with `build_report`. It writes a Markdown report with the headline numbers, model accuracy, inventory
and exceptions, plus the handle of every artifact each number came from. You can also run a playbook from the agent
(`run_playbook`), from the REST API (`POST /api/playbooks/{name}/run`), or on a schedule (see
[Schedules and incidents](scheduling-and-incidents.md)).
