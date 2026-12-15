# Tools

The harness has 94 tools, grouped below by area. Agents call them, playbooks run them in a fixed order, and you can
call any of them yourself:

```bash
tsh tools                       # list them all
tsh tools forecast              # one tool's arguments
tsh call profile_dataset -a handle=ds_1234abcd
```

REST clients call `POST /api/tools/{name}`, and MCP clients see the tools directly; see [Interfaces](interfaces.md).

The **risk** column decides what the approval policy does with a call; see [Governance](governance.md):

- **`read`:** reads data or metadata. Allowed.
- **`compute`:** writes new artifacts and never changes its inputs. Allowed.
- **`write`:** changes something outside the harness, or makes a governed decision. Asks a person.
- **`external`:** sends to partners or other systems. Asks a person.
- **`destructive` tag:** asks a person whatever the risk.

The descriptions below are the first sentence of each tool's own description, which is also what the model sees.
This page is generated from the tool registry.

## Data

Load files and tables into versioned datasets, profile them and map their columns.

| Tool | Risk | What it does |
|---|---|---|
| `load_dataset` | read | Load a time-series dataset (file, cloud URI or connector), map columns to the canonical schema (unique_id, ds, y + covariates) and store it as a dataset artifact. |
| `load_table` | read | Load a reference table (item master, store list, lead times, inventory positions, FX rates) as-is. |
| `profile_dataset` | read | Profile a dataset: size, date range, frequency, history lengths, zeros/missing/negatives, column stats, and the column-role mapping in use. |
| `update_dataset_spec` | compute | Change a dataset's declared frequency, hierarchy, covariates or column roles (new version). |

## Data connections

Work with the connections set up under Settings → Data connections. Queries are read-only; `write_back` needs approval.

| Tool | Risk | What it does |
|---|---|---|
| `browse_connection` | read | List objects in a connection: files/datasets, Delta tables, schemas or tables. |
| `describe_object` | read | Describe a table/file/dataset: columns and types, rows, partitions, Delta version and last operation. |
| `list_connections` | read | List configured data connections and all available connector kinds (with what each can do). |
| `query_connection` | read | Read data from a connection (read-only SQL is validated; row-limited; Delta/Databricks time travel) into a table artifact. |
| `table_history` | read | Delta / Databricks table history: every version with its operation (WRITE, MERGE, ...) and metrics. |
| `test_connection` | read | Check that a connection works (credentials, network, permissions). |
| `write_back` | write | Write an artifact to an external system (warehouse table, Delta table, Parquet dataset). |

## Lakehouse

Delta Lake medallion layers (bronze → silver → gold) on a local folder, ADLS or Databricks.

| Tool | Risk | What it does |
|---|---|---|
| `lake_build_silver` | compute | Promote new BRONZE batches to SILVER: parse and validate (bad rows → quarantine with a reason), resolve duplicates and restatements latest-wins, apply structural data fixes (duplicates, misaligned periods, unit of measure, currency, supersession), and MERGE into the versioned silver table. |
| `lake_diff` | read | Compare two versions of a table (time travel): rows added, removed and changed — e.g. which history a source system restated between two loads. |
| `lake_history` | read | Version history of a lakehouse table (Delta log): versions, operations, row metrics, and the harness audit trail (which batches / runs produced each change). |
| `lake_ingest_bronze` | compute | Land raw data (file, cloud URI, Parquet dataset, Delta table or connector) in a BRONZE table exactly as received, with ingestion metadata. |
| `lake_overview` | read | Show the medallion lakehouse: bronze / silver / gold tables with versions, rows and last operation, plus what each layer means. |
| `lake_publish_gold` | write | Publish a planning run to GOLD tables (demand_forecast at every hierarchy level, inventory_policy, forecast_accuracy, dq_scorecard, exceptions), stamped with run_id so past runs remain comparable. |
| `lake_read` | read | Read a lakehouse table (any layer; optional time travel to a past version) into a table artifact. |

## Data engineering

Help for moving the pipeline into Spark: layout diagnosis, job generation and job-code checks.

| Tool | Risk | What it does |
|---|---|---|
| `check_job_code` | read | Check job code (Python / PySpark / SQL) before it is scheduled: errors block it (shell / subprocess / eval, hard-coded secrets or tokens, DROP / TRUNCATE / DELETE without WHERE, file deletes); warnings name Spark anti-patterns with a fix (collect / toPandas on big data, coalesce(1), Python UDFs, cross joins, groupByKey, count in loops, cache without unpersist, AQE off). |
| `diagnose_data_layout` | read | Measure how a table will behave in Spark before a pipeline touches it: hot keys and null keys that pin one task in a join / aggregation (rows per key, max vs median, top-1 share, Gini), partition skew and too many partitions, small files and file sizes (from the Delta log, or Databricks DESCRIBE DETAIL), how many shuffle partitions the data needs (~128 MB each, AQE settings) and whether a join side can be broadcast. |
| `generate_spark_job` | compute | Write a PySpark job for Databricks: aggregate (group + measures), join (fact + dimension), compact (OPTIMIZE / ZORDER + auto-compaction) or repartition (rewrite with a better layout), with the fixes a diagnosis calls for: two-phase salted aggregation or salted join for hot keys, broadcast for small dimensions, AQE + shuffle partitions sized for the data, repartition by the partition column before writing, MERGE for idempotent upserts. |

## Data quality

Checks and fixes. Every fix writes a new dataset version with lineage.

| Tool | Risk | What it does |
|---|---|---|
| `dq_autofix` | compute | Apply all safe, recommended fixes from a dq_check result in a production-safe order, producing one new dataset version with a full fix log. |
| `dq_check` | compute | Run all production data-quality checks on a dataset (duplicates, gaps, misaligned periods, negatives, outliers, stockout-censored demand, unit-of-measure/currency mismatches, SKU supersession, short/new/ discontinued series, master-data orphans, freshness/late data, restatements, distribution drift). |
| `dq_drop` | compute `destructive` | Remove series or rows (destructive — requires approval). |
| `dq_fix` | compute | Apply one data fix and return a NEW dataset version (the input is never modified; lineage is recorded). |
| `dq_list_checks` | read | List the registered data-quality checks and available fixes. |

## Forecasting and reconciliation

Demand classification, backtests, forecasts and hierarchical reconciliation.

| Tool | Risk | What it does |
|---|---|---|
| `backtest_models` | compute | Rolling-origin backtest of all candidate models (routed by demand class) with MASE/RMSSE/WAPE/bias/ quantile loss/coverage. |
| `classify_demand` | compute | Classify every series as smooth / erratic / intermittent / lumpy / short / inactive (ADI–CV²) and show which model families each class is routed to. |
| `compare_reconciliation` | compute | Score every reconciliation method on a holdout (last h periods): MASE per hierarchy level, so you can pick the method that is most accurate where it matters (e.g. store/SKU for replenishment, total for S&OP). |
| `forecast` | compute | Produce the production forecast: per-series weighted ensemble of the best backtested models, with calibrated prediction intervals (q10/q50/q90). |
| `list_models` | read | List forecasting models, their family, the demand classes they are used for, and reconciliation methods. |
| `reconcile_forecast` | compute | Make forecasts coherent across the hierarchy (Forecast_parent = Σ Forecast_children): builds base forecasts for every aggregate node, reports the incoherence gaps, and reconciles with bottom-up, top-down (historical or forecast proportions), middle-out or MinT (ols, wls_struct, wls_var, mint_cov, mint_shrink). |

## Inventory

Inventory policy and its Monte Carlo check.

| Tool | Risk | What it does |
|---|---|---|
| `compute_inventory_policy` | compute | Turn the probabilistic forecast into inventory decisions per series: safety stock (cycle service level or fill rate, demand + lead-time uncertainty), reorder point, order-up-to level, EOQ, recommended order now (pack/MOQ rounded), weeks of cover, projected stockout date and a status (ok / reorder_now / stockout_risk / overstock). |
| `simulate_service_level` | compute | Monte Carlo check of the policy: simulate demand and lead-time uncertainty under the computed order-up-to levels and report achieved cycle service level and fill rate vs target (gap in percentage points). |

## Scenarios and cold start

What-if runs, price elasticity and forecasts for new items.

| Tool | Risk | What it does |
|---|---|---|
| `coldstart_forecast` | compute | Forecast a new item with no history from similar existing items (analogs by attribute similarity): their launch curves (or recent level) weighted by similarity, with an interval from the analog spread. |
| `estimate_price_elasticity` | compute | Estimate own-price elasticity of demand from history (log-log regression with series fixed effects). |
| `run_scenario` | compute | Run a what-if scenario on top of the baseline forecast: adjust demand (price elasticity / promo lift are estimated from history), lead times or service level, recompute the inventory policy, and compare scenario vs baseline (demand, revenue, safety stock, orders, stockout-risk count). |

## Planning exceptions

Anomalies, forecast monitors and the exception queue.

| Tool | Risk | What it does |
|---|---|---|
| `detect_anomalies` | compute | Find unusual demand: spikes/dips vs the local pattern (promo weeks excluded), persistent level shifts and trend breaks in recent periods. |
| `list_exceptions` | read | List exceptions in the planner work queue, highest severity first. |
| `monitor_forecasts` | compute | Forecast-health monitors per series: tracking signal (persistent bias), bias %, WAPE and 80% interval coverage, with flags for limit breaches. |
| `scan_exceptions` | compute | Turn analysis results into prioritized, de-duplicated exceptions in the planner work queue, each with severity, evidence handle and a suggested action. |
| `update_exception` | write | Acknowledge, resolve or assign an exception (recorded in its history). |

## Trading network and execution

Partners, documents, purchase orders, invoices, promises, disruptions and cases.

| Tool | Risk | What it does |
|---|---|---|
| `approve_purchase_orders` | write | Approve POs for sending. |
| `assess_disruption` | compute | Supply disruption response: project inventory week by week with and without the disruption, find which item-locations run short and when, the revenue at risk, and a costed mitigation plan (rebalance stock, alternate supplier, expedite, allocate). |
| `control_tower` | read | One view across plan and execution: open supply and holds, supplier reliability, case SLAs, planning exceptions, serialization status and how agents are performing. |
| `draft_purchase_orders` | compute | Turn the inventory policy's recommended orders into draft POs, one per preferred supplier and location (MOQ and case-pack rounding from the contract), and validate each draft. |
| `ingest_documents` | compute | Ingest B2B documents in any supported format. |
| `list_cases` | read | List work cases with SLA status (on_track / at_risk / breached), or a partner's view of shared cases. |
| `list_documents` | read | Find B2B documents (by type, partner, PO, status) or show one document with its lines. |
| `list_partners` | read | List trading partners with roles, channel, status and number of contracted items. |
| `match_invoices` | compute | 3-way match invoices against PO, ship notice and goods receipt (price, quantity, duplicates). |
| `network_overview` | read | Snapshot of the trading network: partners by role, documents by type, open POs, invoices on hold, serialized events and active cases. |
| `open_case` | compute | Open a work case with an SLA (P1 4h, P2 24h, P3 72h, P4 1 week), optionally shared with a partner. |
| `partner_scorecards` | compute | Supplier scorecards from the document trail (ack rate/latency, OTIF, ship-notice accuracy, invoice first-pass match, measured lead time). |
| `promise_orders` | compute | Order promising: build time-phased available-to-promise per item from on-hand + open POs − earlier commitments, then confirm each customer order line (full / partial / later / backorder) by priority, FIFO or fair share; draft acknowledgements (855) to send back. |
| `register_partner` | compute | Add or update trading partners (identifiers used to recognise their documents, channel, contract terms: price, MOQ, pack size, lead time, capacity). |
| `release_invoices` | write | Approve invoices for payment. |
| `send_documents` | external | Send approved documents to partners in their channel format (X12 / EDIFACT / JSON) via the outbox. |
| `update_case` | compute | Assign, comment on (internally or with the partner), or move a case through its workflow. |
| `validate_purchase_orders` | compute | Check POs against contract terms (price, MOQ, pack, lead time, capacity), the demand plan (over/under buy vs recommended order, weeks of cover), duplicates, budget and the auto-approval limit. |
| `verify_serialization` | compute | Verify serialized product traceability from EPCIS events: every unit we shipped/received must have been commissioned once, shipped to us, received, not decommissioned, not expired or recalled, and match the ship notice. |

## Schedules

Recurring jobs, run here or as Databricks Jobs.

| Tool | Risk | What it does |
|---|---|---|
| `delete_job` | write | Delete a scheduled job (and its Databricks Job). |
| `job_runs` | read | Run history of a job (local log, or the Databricks runs with links): status, times, errors, headline results. |
| `list_jobs` | read | List scheduled jobs: what, when (plain words), where, next runs and the last run's status. |
| `pause_job` | write | Pause (enabled=false) or resume (enabled=true) a job's schedule, here and on Databricks. |
| `plan_job` | read | Check a schedule before saving it: when it will run next (plain words + the next times), what runs, and for Databricks the exact job definition, entry script, package and secret keys it needs. |
| `run_job_now` | write | Run a scheduled job right now (here, or trigger the Databricks Job), outside its schedule. |
| `schedule_job` | write | Save a scheduled job (or change one with job_id): a playbook, tool, agent request or job code on a cron / interval schedule, run here or deployed as a Databricks Job. |

## Incidents

Incidents opened by failed job runs.

| Tool | Risk | What it does |
|---|---|---|
| `get_incident` | read | One incident's full report: the failing tool calls with errors, a hint, the run and the tool timeline. |
| `list_incidents` | read | Incidents from scheduled job runs: what failed, when, how often, and where it was filed (Azure DevOps, webhook). |

## Reports

Run reports with the source of every number.

| Tool | Risk | What it does |
|---|---|---|
| `build_report` | compute | Write a Markdown run report from a planning run's summary and artifact handles; returns the report handle. |

## Presentation

Charts, diagrams and the visuals shown in the chat.

| Tool | Risk | What it does |
|---|---|---|
| `draw_diagram` | read | Draw a diagram in the conversation: process flows (how the weekly plan runs, how an invoice is matched), supply-network maps (suppliers → us → customers, with document flows), decision trees, data lineage, system architecture. |
| `list_datasets` | read | List data you can work with: built-in demo datasets and files the user uploaded in the chat (with their columns), so you can call load_dataset / run_playbook with the right source and column mapping. |
| `present` | read | Show the user a chart or table in the conversation and get its key numbers. |
| `run_demo` | compute | Set up the end-to-end demo: run the weekly planning playbook on a demo dataset, then load a realistic trading network on top of it (partners, X12/EDIFACT/EPCIS documents, receipts, customer orders), match invoices, score suppliers, draft POs from the plan, promise customer orders and assess a supplier delay. |
| `visualize` | read | Draw any chart or table in the conversation from harness data (forecasts, actuals, inventory policy, backtests, scenarios, documents, invoices, supplier scorecards, exceptions, cases). |

## Governance

Knowledge base, automation rules, agent profiles, model routes and the audit trail.

| Tool | Risk | What it does |
|---|---|---|
| `add_knowledge` | compute | Add a policy / SOP / decision-criteria document to the knowledge base. |
| `add_rule` | write | Add an automation rule: when <event> with <conditions>, run <tool \| playbook \| agent \| case>. |
| `audit_trail` | read | Query the tamper-evident audit trail (who did what, when, with which inputs/outputs) and verify its hash chain. |
| `create_agent_profile` | write | Create or update an agent from a plain-language profile (intent, objectives, tasks, decisions, rules, autonomy). |
| `list_agent_profiles` | read | List agent profiles with autonomy level, enforced guardrails and trust metrics. |
| `list_model_routes` | read | Show which model serves each task class, the registered providers and how often each model was used. |
| `list_rules` | read | List automation rules and their recent executions. |
| `remove_rule` | write | Remove an automation rule. |
| `run_agent_profile` | compute | Give a task to a profiled agent; its actions are bound by its guardrails and autonomy level. |
| `search_knowledge` | read | Search company policies, SOPs and decision criteria. |
| `set_autonomy` | write | Change an agent's autonomy level (a governance decision: needs approval and is signed in the audit trail). |

## Playbooks

Fixed sequences of the tools above.

| Tool | Risk | What it does |
|---|---|---|
| `list_playbooks` | read | List available playbooks, their steps and parameters. |
| `run_playbook` | compute | Run a deterministic end-to-end playbook (same tools, fixed order, full lineage). |

## Core

Artifacts, lineage, skills and delegation to specialist agents.

| Tool | Risk | What it does |
|---|---|---|
| `artifact_lineage` | read | Trace how an artifact was produced (parents, parameters) back to the raw source. |
| `delegate` | compute | Delegate a self-contained task to a specialist agent and get back its final answer + artifact handles. |
| `list_artifacts` | read | List artifacts (datasets, forecasts, reports...) with their handles, newest first. |
| `load_skill` | read | Load the full instructions of a skill (step-by-step playbook) by name. |
| `preview_artifact` | read | Show metadata and the first rows of an artifact. |
