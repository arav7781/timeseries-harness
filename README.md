<p align="center">
  <img src="docs/assets/banner.png" width="100%" alt="TSH, TimeSeries Harness. Plan, forecast, execute: forecasting, inventory optimization, supply chain planning, data integrity and agentic workflows.">
</p>

# TimeSeries Harness (`tsh`)

An agentic harness for supply-chain planning and execution. You ask one agent in plain language, and it runs
deterministic tools to answer. It cleans data, forecasts, reconciles hierarchies and sets inventory policy. It also
runs what-if scenarios, handles disruptions, drafts and checks purchase orders, matches invoices and explains the
results with charts and diagrams.

The language model plans and explains. Every number comes from code: a numeric verifier checks each number in an
answer against the tool outputs of that conversation. Anything that writes data or reaches a partner waits for human
approval. Each such action is recorded in a hash-chained audit trail.

The design follows the DeepSeek harness: everything is a plugin, services live in a shared registry, and events are
typed. The session log is append-only, and the model's view is derived from that log. Tools run through a pipeline of
validation, policy, guardrails, execution and audit.

## Quick start

```bash
uv sync --all-extras          # Python 3.12; or: uv sync --extra web --extra mcp
tsh init                      # writes tsh.yaml + .env.example (skips tsh.yaml if it exists)
tsh doctor                    # plugins, LLM routes and connectors
tsh demo                      # ~40 s: weekly plan on real Walmart M5 data + a simulated B2B trading network
tsh serve --port 8765         # open http://127.0.0.1:8765, then Models → Add model
```

Pick a model in the UI (**Models → Add model**: Claude, OpenAI, Azure OpenAI, Gemini, Vertex AI, OpenRouter, Groq,
Ollama and more), or from the terminal: `tsh llm add claude -p anthropic` (asks for the key). Setting
`DEEPSEEK_API_KEY` in the environment, or in a `.env` listed under `env_files`, also works.

Re-running `tsh demo` starts the trading network fresh. The previous one is moved to `.tsh/archive/`, not deleted.

Then ask, for example:

- *What if demand in California rises 15%? Compare orders, safety stock and stockout risk.*
- *What happens to safety stock if we raise the service level to 98%?*
- *Supplier SUP2 is 4 weeks late: what is the impact and what do you recommend?*
- *Show the forecast for the item-store most at risk of stocking out.*
- *Chart weekly demand by state for the last year.*
- *Draw our supply network: suppliers, us and customers, with the documents they exchange.*
- *Why are invoices on hold, and how much money is at risk?*
- *Draft purchase orders from the plan and approve the clean ones.* (This one stops for your approval.)

To work on your own data, attach a CSV, Parquet or Excel file in the chat (📎 or drag and drop) and ask the agent to plan on it.

## The web UI: one agent, one conversation

The UI has no separate pages or dashboard. Each answer shows its work inline:

- **Steps:** each tool the agent runs, live, with its arguments and result under *details*.
- **Visuals:** forecast fan charts, model leaderboards, reconciliation before/after views, what-if comparisons, disruption
  impact and mitigation plans, supplier scorecards, invoice holds, any chart built from harness data (`visualize`), and
  diagrams of flows and networks (`draw_diagram`). Each visual has a caption saying what it shows.
- **Approval cards:** shown for write or external actions. Approve or reject them in place; the decision is audited.
- **A verification badge:** for example *39/39 numbers traced to tool output*. Numbers that cannot be traced are listed
  under the answer.

Conversations are stored server-side and replay with their visuals.

## Bring any model

Models are plugins too. **Settings → Models** lists every provider as a tile; fill in the form, press **Test** (one short
prompt plus the endpoint's model list, with latency and tokens per second), and save. A saved model works at once, with
no restart.

| Group | Providers |
|---|---|
| Model labs | Anthropic Claude (native API: adaptive thinking, tool use, prompt caching), OpenAI, Google Gemini, Mistral, xAI, DeepSeek |
| Cloud platforms | Azure OpenAI / AI Foundry (API key or Entra ID), Google Vertex AI (Application Default Credentials), Databricks Model Serving |
| Routers and fast inference | OpenRouter, Groq, Cerebras, Together, Fireworks, a LiteLLM proxy (Bedrock, Vertex, Cohere and 100+ more behind one key) |
| Self-hosted | Ollama, vLLM / TGI / SGLang, LM Studio, any OpenAI-compatible endpoint |

**Routing** decides which model does what. Agents ask for a task class (`model: task:reasoning`). You pick a default
for every task, or a model per task: a strong model for reasoning, a fast cheap one for extraction. If a model loses
its key, routing falls back to the next model in the `llm.router` order.

The same store is reachable three ways:

```bash
tsh llm providers                                   # what you can add
tsh llm add claude -p anthropic -s effort=high      # the key is asked for (hidden) or read with --key-env
tsh llm add local -p ollama -s model=qwen3:14b --default
tsh llm pin extract groq_fast                       # task -> model
tsh llm test claude
tsh llm list
```

```yaml
# tsh.yaml: the same thing as code (any provider entry of llm.openai / llm.anthropic)
patch:
  - id: llm.anthropic
    config:
      providers:
        claude: {api_key: "${env:ANTHROPIC_API_KEY}", model: claude-opus-5-5, effort: high}
  - id: llm.core
    config: {pins: {"*": claude}}
```

Claude needs the optional SDK: `uv sync --extra anthropic`. Vertex AI uses `google-auth` (`--extra gcp`), and Entra ID
sign-in for Azure uses `azure-identity` (`--extra azure`). A plugin can add a provider tile with
`register_llm_provider({...})`.

## Configure everything from the UI

Companies adapt the harness to their stack from the browser. Nothing has to be forked or edited by hand:

- **Data connections:** data lakes, warehouses and databases, with test, browse, preview, schema mapping and validation.
- **Models:** providers, keys, testing and per-task routing (above).
- **Schedules:** recurring jobs, run here or as Databricks jobs.
- **Plugins:** switch any plugin on or off (dependants follow). **Settings** opens a form generated from the plugin's
  `Config` model: approval policy, forecasting defaults, guardrails and so on. Settings are validated before they are
  saved. **Restart now** applies them.

UI changes are written to `.tsh/settings.yaml` as ordinary patch rows, applied after `tsh.yaml`. Secrets go to
`.tsh/secrets.env` (mode 600, git-ignored) and are referenced as `${env:…}`; the API never returns them. So the UI,
the CLI and `tsh.yaml` stay interchangeable: `tsh profile --dump-config` shows the merged result.

## Other interfaces

| Interface | Command | Notes |
|---|---|---|
| CLI | `tsh --help` | `run <playbook>` (no LLM needed), `call <tool>`, `chat`, `llm`, `doctor`, `audit`, `plugins`, `tools` |
| REST + SSE | `tsh serve` | OpenAPI docs at `/docs`; live events at `/api/events` |
| MCP | `tsh mcp` | `claude mcp add tsh -- tsh mcp`. Write tools are hidden unless `--allow-write` is set. |

## What is inside

- **Data and connectors:** CSV, Parquet, Excel; S3, GCS and Azure Blob/ADLS (fsspec); Postgres, MySQL, SQL Server and
  Synapse, Redshift, Athena, BigQuery, Snowflake, Databricks SQL; Delta Lake medallion layers (bronze, silver, gold).
- **Data quality:** schema, time-index, value, censoring, unit-of-measure, lifecycle, master-data, freshness and drift
  checks. Safe auto-fixes write a new dataset version with lineage.
- **Forecasting:** demand classification, statistical and ML models, rolling-origin backtests, an honest weighted
  ensemble and conformal intervals.
- **Reconciliation:** bottom-up, top-down, middle-out, OLS/WLS and MinT-shrink, with method comparison.
- **Inventory:** safety stock, reorder point, order-up-to and orders, checked with a Monte Carlo service-level simulation.
- **Planning exceptions:** a prioritised queue of planning exceptions.
- **What-if and cold start:** demand shocks, price changes (elasticity), promotions, lead times, service level; cold-start
  forecasts from analog items.
- **Execution:** a partner registry; X12, EDIFACT, EPCIS and GS1 documents; three-way invoice match; PO drafting and
  checks; available-to-promise; supplier scorecards; disruption assessment with costed mitigations; serialization
  checks; cases with SLAs.
- **Governance:** approvals and guardrails, agent profiles with autonomy levels, a knowledge base of policies and SOPs,
  routing models per task, and the hash-chained audit trail.

`docs/PLAN.md` holds the design and `docs/COMPETITIVE.md` the comparison with TraceLink OPUS.

## Configuration

`tsh.yaml` selects a profile, a set of plugin bundles. It patches plugin config by row id, and can load dotenv files
through `env_files`. Secrets are referenced as `${env:NAME}` and are redacted from logs and tool output.

- `tsh profile --dump-config` shows the composed plugin tree.
- `tsh doctor` checks plugins, LLM routes and connectors.

## Tests

```bash
uv run pytest -q              # unit + integration (a scripted LLM drives the agent loop; no network needed)
```

## Credits

Brand marks for data sources and model providers come from [Simple Icons](https://simpleicons.org) (CC0). The
trademarks belong to their owners; their use here does not imply endorsement.
