# TimeSeries Harness (`tsh`): plan for a plug-and-play agentic forecasting harness for supply chain

## Context

Supply-chain demand planning still relies on manual data-science work. Someone pulls data from the warehouse, cleans it, fixes data issues, picks models, backtests them, reconciles across levels, sets safety stock, chases exceptions and writes a report every cycle. The goal is an **agent harness** that automates this loop end to end and is **plug and play**: every connector, model, tool, agent and interface is a plugin you can swap or add.

The design follows **DeepSeek Harness** ([github.com/deepseek-ai/deepseek-harness](https://github.com/deepseek-ai/deepseek-harness)):
- Everything is a plugin, and there is no privileged core.
- Services live on a shared `ctx` under stable keys.
- Plugins declare their dependencies with `inject`, and load order follows from those declarations.
- Events are typed, with `emit`, `waterfall` and `bail` modes.
- Every registration can be reversed: each returns a disposer.
- The session log is append-only, and the model's history is derived from it ("model-visible means logged").
- Tools pass through a pre- and post-execution pipeline with `allow`/`deny`/`ask` approval.
- Profiles are made of bundles, with YAML patch overlays on top.

The forecasting design borrows from **TimeCopilot** (arXiv 2509.00616) and **TimeSeriesScientist** (arXiv 2510.01538). The LLM *orchestrates and explains*. Every number comes from deterministic code.

The project folder started empty, so this is a greenfield build.

### Decisions (confirmed with user)
- **Language:** Python. DeepSeek's kernel concepts are ported to Python, and the forecasting libraries run in-process.
- **LLM in v1:** DeepSeek through an **OpenAI-compatible adapter**, using the `openai` Python SDK with `base_url`. The same adapter covers OpenAI, Azure OpenAI, Ollama and vLLM. The adapter seam stays open for more providers later.
- **Supply-chain scope:** forecasting, inventory optimization, hierarchical reconciliation, anomaly and exception management, what-if scenarios and cold start, plus **all common production data-management issues** (see §5).
- **Interfaces:** CLI, REST API, Web UI and MCP server. No scheduler in v1; it is a later phase.

### Environment facts
- The machine is arm64 macOS with `uv 0.11`, Python 3.11/3.14 and Docker.
- Pin **Python 3.12** with uv (`.python-version`), because that version has the best wheel coverage for numba, statsforecast, LightGBM and torch.

---

## 1. Architecture

```
            ┌──────────── Interfaces (plugins) ────────────┐
            │  CLI (tsh)   REST/SSE (FastAPI)   Web UI   MCP│
            └──────────────────────┬───────────────────────┘
                                   │ ctx.sessions / ctx.agents
┌──────────────────────── Kernel (ported Cordis ideas) ─────────────────────────┐
│ Context(service registry) · Plugin(inject/apply/Config) · EventBus · Effects  │
│ Loader(entry points + profiles + YAML patches) · Config(pydantic, ${env:X})   │
└───────────────────────────────────────────────────────────────────────────────┘
 core plugins: session-log · artifact-store · tool-registry+pipeline · agent-loop
               approvals · compaction · subagents · skills · numeric-verifier
 llm plugins:  openai-compat (DeepSeek default) · scripted (tests/offline)
 domain plugins (each registers tools + services):
   connectors/*  quality/*  forecasting/*  reconcile  inventory  exceptions  scenarios  reporting
 agents:       orchestrator · data-steward · forecast-scientist · inventory-planner · analyst
```

**Core principle:** the LLM never sees raw tables. Tools return compact JSON summaries plus **artifact handles** (`ds_…`, `fc_…`, `bt_…`) that point to Parquet files in the run's artifact store. All computation happens in code. A **numeric-verifier** hook checks every number in a final answer against the tool results logged in that session and flags any number it cannot trace.

---

## 2. Repository layout

```
TimeSeries - Harness/
  pyproject.toml            # uv/hatchling; extras: [aws] [gcp] [azure] [snowflake] [databricks]
                            #   [sql] [foundation] [neural] [web] [mcp] [all]
  .python-version           # 3.12
  docs/PLAN.md              # this plan (copied in first)
  docs/architecture.md, docs/cookbook/adding-a-plugin.md
  profiles/default.yaml     # bundles: base, forecasting, quality, supply-chain, web, mcp
  profiles/headless.yaml    # no UI; for pipelines/CI
  tsh.example.yaml          # project config (connectors, llm, policy, defaults)
  src/tsharness/
    kernel/    context.py plugin.py events.py effects.py loader.py config.py errors.py
    core/
      session/   log.py (append-only JSONL SessionEvent) store.py derive.py
      artifacts/ store.py (Parquet + JSON, handle ids, lineage metadata)
      tools/     definition.py (ToolDefinition, risk) registry.py pipeline.py
      agent/     agent.py loop.py subagents.py compaction.py prompts.py
      approvals/ policy.py service.py
      skills/    loader.py (markdown playbooks with frontmatter)
      verify/    numeric_verifier.py
    llm/       base.py (LlmAdapter, GenerateOptions, StreamChunk, LlmFailure)
               openai_compat.py scripted.py
    data/      schema.py (canonical long format + pandera contracts) frames.py calendar.py
    connectors/ base.py files.py object_store.py (fsspec: s3/gcs/abfs) sql.py (SQLAlchemy:
               postgres/mysql/mssql/synapse/redshift) bigquery.py snowflake.py databricks.py athena.py
    quality/   checks/ (one module per issue family) fixes.py report.py contracts.py drift.py
    forecasting/ base.py (Forecaster) registry.py classify.py features.py backtest.py metrics.py
               ensemble.py models/ (stats.py ml.py foundation_chronos.py foundation_timesfm.py neural.py)
    reconcile/ hierarchy.py reconcile.py
    inventory/ policy.py simulate.py
    exceptions/ anomaly.py monitors.py queue.py
    scenarios/ whatif.py coldstart.py
    reporting/ report.py charts.py templates/
    tools/     one module per domain that wraps the functions above as ToolDefinitions
    agents/    definitions/*.md (system prompt + allowed tools + model) plugin.py
    skills/    weekly-demand-review.md new-product-launch.md promo-planning.md data-incident.md
    playbooks/ weekly_forecast.py (deterministic DAG of the same tools, no LLM required)
    interfaces/ cli.py api/ (app.py routes/ sse.py) web/ (static SPA) mcp_server.py
    bundles/   base.py forecasting.py quality.py supply_chain.py connectors.py web.py mcp.py
  examples/   generate_synthetic.py (retail SKU×store data with injected DQ issues) notebooks/
  tests/      unit/ (per module) integration/ (scripted-LLM end-to-end) fixtures/
```

**Plugin discovery** uses the Python entry-point group `tsharness.plugins`. A third-party package such as `tsh-plugin-sap` registers that entry point, and its plugin appears in `tsh plugins list`. This mirrors DeepSeek's `dsh-plugin` topic.

---

## 3. Kernel and core interfaces (Python port of the DeepSeek seams)

```python
class Plugin(Protocol):
    name: str
    inject: tuple[str, ...] = ()           # required services, e.g. ("tools", "artifacts")
    Config: type[BaseModel] | None = None  # pydantic schema validated from YAML
    def apply(self, ctx: Context, config: BaseModel) -> None: ...

class Context:   # service registry + scoped effects
    def provide(self, key: str, service) -> Disposer
    def __getattr__(self, key)               # ctx.tools, ctx.llm, ctx.connectors, ...
    def on(self, event: str, fn, mode="emit") -> Disposer
    def effect(self, setup) -> Disposer      # all registrations reversible; plugin reload unwinds them
```

- **Loader:**
  1. Read the profile, a list of bundles; each bundle is a list of plugin rows (`id`, `use`, `config`, `disabled`).
  2. Apply `tsh.yaml` and any `--patch` overlays by row `id`.
  3. Topologically sort by `inject`, then apply in order.
  4. `tsh profile --dump-config` prints the composed tree.
- **EventBus modes:** `emit` (fire and forget), `waterfall` (a listener may rewrite the payload or short-circuit), `bail` (the first non-None result wins), `parallel`.
- **Events:** `turn/start`, `agent/pre-step`, `llm/request`, `tool/pre-execute`, `tool/post-execute`, `tool/result`, `turn/end`, `artifact/created`, `approval/requested`, `dq/issue`, `exception/raised`.
- **ToolDefinition:**
  - Fields: `name`, `description`, `Args` (a pydantic model that becomes the JSON schema), `execute(args, run)`, `risk` (one of `read`, `compute`, `write`, `external`), `timeout_s`, `concurrency_safe`.
  - `execute` returns `ToolResult(summary: dict, artifacts: list[Handle], display: str|None)`.
  - Calls to a tool that was not offered in the current step fail with `UNKNOWN_TOOL`.
- **Tool pipeline:** `pre-execute` returns allow, deny, ask or cancel. A guard can deny but cannot allow. On `ask`, the **ApprovalService** routes the request to whichever interface is attached: a CLI prompt, a Web UI modal or a REST endpoint.
  - Default policy: `read` and `compute` are allowed.
  - `write` (writing back to a warehouse, mutating a dataset in place) and `external` (sending email or creating tickets) ask first.
  - The MCP server denies `write` by default.
- **Agent loop:** a *step* is one LLM request plus the tool calls it makes; a *turn* is a sequence of steps.
  - Tool calls marked `concurrency_safe` run in parallel, and all of their results are appended together.
  - Each turn has a step budget, and the agent may retry on a transient `LlmFailure`.
- **Compaction:** when the estimated context passes a threshold, older tool results are summarized into a logged compaction event. Artifact handles survive compaction, so nothing is lost.
- **Subagents:** `ctx.agents.spawn(definition, task, inherit="summary")`. The orchestrator delegates to the specialists, and each specialist sees only its own tool allowlist.
- **LlmAdapter:**
  - `stream(GenerateOptions) -> AsyncIterator[StreamChunk]` emits `text-delta`, `reasoning-delta`, `tool-call-delta`, `usage` and `finish`.
  - Also `list_models()` and `provider_info`.
  - Errors are normalized to `LlmFailure` (`CONTEXT_WINDOW_EXCEEDED`, `TIMEOUT`, `RATE_LIMIT`, `EMPTY_RESPONSE`).
  - **openai_compat:**
    - Config fields are `base_url`, `api_key: ${env:DEEPSEEK_API_KEY}` and `model`.
    - DeepSeek is the default, at `https://api.deepseek.com`.
    - At startup, confirm the model ids against `GET /models` instead of hard-coding them.
  - **scripted:** replays fixed tool-call sequences, for tests and offline demos.

---

## 4. Domain modules (all deterministic code, each exposed as tools)

**Data layer**
- **Canonical schema:** long format `unique_id, ds, y`, plus exogenous columns (price, promo, inventory_on_hand, …), a static attribute table and a hierarchy table.
- **Engines:** DuckDB and Polars do the heavy lifting, and data is converted to pandas at model boundaries.
- **Lineage:** every transform records its lineage (parent handles, parameters, code version) in the artifact metadata.

**Connectors** (plugins; the SDKs are optional extras)
- **Interface:** `Connector`: `test()`, `list_objects()`, `describe(obj)`, `read(query|path, …) -> Handle`, `write(handle, target)`. `write` carries `risk=write`, so it needs approval.
- **Files:** local CSV, Parquet, Excel and JSON.
- **Object stores (fsspec):** S3 (`s3fs`), GCS (`gcsfs`), Azure Blob/ADLS (`adlfs`).
- **Warehouses:** BigQuery, Snowflake, Redshift, Databricks SQL, Athena (`pyathena`), Azure Synapse/SQL Server, Postgres and MySQL (SQLAlchemy).
- **Credentials:**
  - Credentials come from each cloud's default chain (AWS profile, GCP ADC, Azure `DefaultAzureCredential`) or from `${env:…}` references.
  - Secrets never reach the LLM or the logs; a redaction filter enforces this.
- **SQL safety:** the read tool accepts read-only SQL only, validated with `sqlglot` (SELECT/WITH only), and every read has a row limit.

**Forecasting** (`ctx.models` registry; one `Forecaster` interface: `fit_predict(train, h, freq, quantiles, X_future) -> ForecastFrame`)
- **Demand classification:** ADI/CV² sorts each series into smooth, erratic, intermittent or lumpy, and that decides which model families are candidates. Series with short history are routed to cold start.
- **Statistical models** (statsforecast): Naive, SeasonalNaive, AutoETS, AutoARIMA, AutoTheta, CrostonOptimized, ADIDA, IMAPA, TSB.
- **ML models:** mlforecast with LightGBM, using lags, rolling statistics, calendar features, holidays, price and promo exogenous inputs, and quantile objectives.
- **Optional extras:**
  - `[foundation]` adds Chronos-2 and TimesFM. TimesFM's license must be checked first, and the plugin flags it.
  - `[neural]` adds neuralforecast (NHITS, TFT).
- **Backtest and selection:**
  - **Backtest:** rolling-origin, with configurable windows and step.
  - **Metrics:** MASE, RMSSE, WAPE, bias, pinball/CRPS, and interval coverage.
  - **Leaderboard:** the winner is chosen per series or segment.
  - **Ensembles:** median, or CV-weighted with shrinkage and bounds. Weights are fixed using validation windows only.
  - **Choosing:** the LLM picks among *computed* candidates and must cite the leaderboard handle.
- **Reconciliation** (implemented in numpy so it does not depend on fast-moving library APIs). It enforces coherence, Forecast_parent = Σ Forecast_children, over any hierarchy such as SKU → store → region → total.
  - **Coherence diagnostic:** detects incoherent base forecasts and reports the gap per parent. Example: Total 11,000 vs North 6,500 + South 4,000 = 10,500, a gap of 500.
  - **Bottom-up:** forecast the leaves (SKU/store) and aggregate upward. Simple and coherent by construction, but weak on sparse or intermittent leaves.
  - **Top-down:** forecast the top and disaggregate it. Proportions can be the average of historical proportions, proportions of historical averages, or forecast proportions. Best when the aggregate is more stable.
  - **Middle-out:** forecast at a chosen level such as region or warehouse, aggregate upward and disaggregate downward.
  - **MinT (Minimum Trace):** ỹ = S(SᵀW⁻¹S)⁻¹SᵀW⁻¹ŷ, where S is the summing matrix and W the covariance of the base forecast errors. Variants:
    - `ols` (W = I)
    - `wls_struct` (W = diag(S·1))
    - `wls_var` (diagonal of the residual variances)
    - `mint_cov` (full covariance)
    - `mint_shrink` (Schäfer–Strimmer shrinkage of the covariance)
  - **Default:** `mint_shrink`, because the full covariance is unstable when data is limited.
  - **Checks:** after reconciliation, a coherence check (maximum |parent − Σ children| below 1e-6) confirms the result, and a non-negativity clip with re-aggregation applies for demand.

**Inventory optimization**
- **Safety stock:** computed from forecast quantiles together with a lead-time distribution, for either a cycle service level or a fill-rate target.
- **Policy outputs:** reorder point, EOQ, and the policy parameters for periodic-review (R,S) and continuous (s,S) systems.
- **Order recommendations:** projected on-hand, stockout dates, and recommended order quantities that respect MOQ and pack size.
- **Validation:** a Monte Carlo simulator checks the achieved service level.

**Anomalies and exceptions**
- **Detection:** outliers (rolling MAD/IQR, STL residuals), level shifts and structural breaks.
- **Monitoring:** a tracking signal and bias, and accuracy breaches compared with the last cycle.
- **Exception queue:** each entry has a severity, owner, evidence handle and a suggested action. Entries are persisted and can be listed and acknowledged through the API.

**What-if and cold start**
- **Scenario overrides:** price, promo flags, lead-time shocks and demand shocks, rerun through the same pipeline, with a scenario-versus-baseline comparison.
- **Cold start:** analog SKUs are matched by attribute similarity, with foundation models as an optional fallback.

**Reporting**
- **Formats:** Markdown and HTML run reports with Plotly charts: forecast fans, leaderboard, DQ scorecard, inventory table and exceptions.
- **Narrative:** text written by the analyst agent, which must pass the numeric verifier.

---

## 5. Production data-management issues (the Data Steward's checklist)

Each check is a plugin that returns `Issue(code, severity, affected_series, evidence_handle, suggested_fix)`.
- **Fixes:** each fix is a separate tool that writes a new dataset version, never in place, and records lineage.
- **Approval:** destructive fixes ask first.
- **Report:** every issue lands in a DQ scorecard per run.

| Family | Checks |
|---|---|
| Schema & contracts | Missing or extra columns, type drift between loads, pandera contract violations, schema drift alerts |
| Time index | Duplicate (id, ds) rows, gaps and missing periods, irregular frequency, timezone or DST misalignment, mixed grains (daily vs weekly), fiscal calendars (4-4-5, 4-5-4) mapped to the calendar |
| Values | Negative sales (returns), zero vs missing confusion, extreme outliers, constant or flat-lined series, impossible values |
| Demand censoring | Stockout periods (zero sales with zero on-hand) flagged and imputed, so lost sales do not drag the forecast down |
| Units & currency | Unit-of-measure or pack-size mismatches across sources, mixed currencies, price outliers |
| Product lifecycle | New SKUs with short history, discontinued SKUs, **supersession chains** (old SKU → new SKU history stitching), intermittent series |
| Master data | Orphan SKUs or locations missing from the hierarchy, conflicting hierarchy assignments, duplicate master records |
| Freshness & restatement | Data lag beyond SLA, late-arriving data, restated history (diffs against the previous snapshot), partial last period |
| Drift | Distribution shift (PSI/KS) against the baseline window, promo-calendar mismatch |
| Pipeline hygiene | Idempotent reruns: the same input produces the same handle hash; snapshot "as-of" reads; reproducible seeds |

---

## 6. Agents and skills

Agents are defined as Markdown files with frontmatter giving the model, allowed tools and step budget. The orchestrator delegates to specialists through subagents.
1. **Orchestrator:** talks to the user, plans the run, delegates, and assembles the final answer.
2. **Data Steward:** connects, profiles, runs the §5 checks, proposes and applies fixes, and publishes the canonical dataset.
3. **Forecast Scientist:** classifies demand, builds features, selects candidates, backtests, ensembles and reconciles.
4. **Inventory Planner:** sets safety stock, reorder points and orders, and runs scenarios and cold start.
5. **Analyst:** works the exception queue, writes the narrative, builds charts and produces the report.

**Skills** are Markdown playbooks that the orchestrator can load on demand: weekly demand review, new product launch, promo planning and data incident response.

**Playbooks** are deterministic Python DAGs of the *same tools*. `tsh run weekly-forecast` works with no LLM at all, which matters for production reliability. The agent can run a playbook or adapt it.

---

## 7. Interfaces

- **CLI (typer)** `tsh`:
  - `init`, `chat`, `run <playbook>`, `forecast` (direct, no LLM), `connectors list|test`.
  - `plugins list`, `profile --dump-config`, `doctor`, `serve`, `mcp`.
- **REST (FastAPI):**
  - `/sessions` and `/sessions/{id}/messages` (SSE stream of session events), `/runs`.
  - `/artifacts/{handle}` (preview and download), `/approvals` (pending, approve, reject), `/exceptions`, `/connectors`.
- **Web UI:** a static SPA served by FastAPI, with no Node build step: vanilla JS and htmx, with Plotly vendored locally.
  - A chat panel that streams tool calls.
  - A run viewer with forecast charts, leaderboard and DQ scorecard.
  - An approvals inbox and an exception queue.
- **MCP server:** uses the official `mcp` Python SDK (FastMCP) over stdio and streamable HTTP.
  - It exposes the domain tools, with `write` tools denied by default, and runs and reports as resources.
  - Register it with: `claude mcp add tsh -- uv run tsh mcp`.

---

## 8. Build order (each phase ends with green tests)

0. **Setup:**
   - Run `git init` (no commits unless asked).
   - Create `pyproject.toml` (uv, Python 3.12, ruff, pytest, mypy).
   - Copy this plan to `docs/PLAN.md`.
1. **Kernel:** Context, Plugin, EventBus, effects, Loader, profiles, patches, config with env substitution. Unit tests cover dependency ordering, disposal and patches.
2. **Core:** session log and derivation, artifact store, tool registry and pipeline, approvals, the scripted LLM, the agent loop, compaction, subagents, the numeric verifier.
3. **LLM:** the OpenAI-compatible adapter (DeepSeek), with streaming tool-call assembly, error normalization and `list_models`.
4. **Data and connectors:**
   - Canonical schema, then the file and fsspec connectors, then SQL, BigQuery, Snowflake, Databricks and Athena.
   - Cloud connectors are unit-tested against fakes; moto covers S3.
   - Live tests run only when credentials are present.
5. **Quality:** all §5 check families, fixes, contracts, drift and the scorecard.
6. **Forecasting:** classification, features, statistical and ML models, backtest, metrics, ensemble, reconciliation, and the optional foundation and neural plugins.
7. **Supply chain:** inventory policy and simulation, anomalies and exception queue, what-if and cold start, reporting.
8. **Agents:** agent definitions, skills and the `weekly_forecast` playbook.
9. **Interfaces:** CLI, then REST and SSE, then the Web UI, then MCP.
10. **Finish:** the synthetic data generator, end-to-end tests, the README, and the cookbook for adding a plugin.

**Key dependencies:**
- **Core:** pydantic, pyyaml, typer, rich, duckdb, polars, pandas, pyarrow, numpy, scipy, statsforecast, mlforecast, lightgbm, hierarchicalforecast, pandera, sqlglot, fsspec, openai, httpx, plotly.
- **Extras:** fastapi/uvicorn/sse-starlette, mcp, s3fs/boto3, gcsfs/google-cloud-bigquery, adlfs/azure-identity, snowflake-connector-python, databricks-sql-connector, pyathena, sqlalchemy plus drivers, chronos-forecasting, timesfm, neuralforecast.

---

## 9. Verification

1. `uv run pytest`: unit tests for each module, plus integration tests in which a **scripted LLM** drives the full agent loop.
   - The loop runs ingest, DQ, forecast, reconciliation, inventory and report, with no network.
   - The tests assert on approvals, compaction and numeric-verifier flags.
2. `uv run python examples/generate_synthetic.py`, then `uv run tsh run weekly-forecast --data examples/data/retail.parquet`. Check that:
   - The DQ scorecard detects every injected issue: duplicates, gaps, negatives, a unit-of-measure mismatch, a supersession and stockouts.
   - The ensemble has a lower backtest MASE than SeasonalNaive on the synthetic data.
   - The reconciled forecasts are coherent, with sums matching within 1e-6.
   - The inventory simulation reaches the target service level within ±2pp.
3. **Live LLM:** with `DEEPSEEK_API_KEY` set, run `uv run tsh chat` and ask "Forecast the next 12 weeks for region North and recommend orders". Confirm that:
   - The tool calls stream.
   - A write-back to the warehouse asks for approval.
   - Every number in the final answer is verified.
4. `uv run tsh serve`, then open `http://127.0.0.1:8765`. Chat, view the forecast chart and approve a pending action.
5. `claude mcp add tsh -- uv run tsh mcp`, then call `profile_dataset` and `forecast` from Claude Code.
6. `uv run tsh doctor`: checks the plugin load order, connector connectivity (where configured) and LLM reachability.
7. `ruff check` and `mypy src` are both clean.

## Sources
- DeepSeek Harness repo and docs (`docs/architecture.md`, `cordis-primer.md`, `cookbook/adding-a-package.md`, `subsystems/tools.md`, `subsystems/llm-streaming.md`): https://github.com/deepseek-ai/deepseek-harness
- TimeCopilot: https://github.com/TimeCopilot/timecopilot and https://arxiv.org/abs/2509.00616
- TimeSeriesScientist: https://arxiv.org/abs/2510.01538
- Chronos-2 at Decathlon (supply-chain use of a foundation model): https://aws.amazon.com/blogs/machine-learning/how-decathlon-runs-demand-forecasting-at-scale-with-chronos-2/
