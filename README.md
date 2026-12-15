<p align="center">
  <img src="docs/assets/banner.png" width="100%" alt="TSH, TimeSeries Harness. Plan, forecast, execute: forecasting, inventory optimization, supply chain planning, data integrity and agentic workflows.">
</p>

<p align="center">
  <img alt="Python 3.11+" src="https://img.shields.io/badge/python-3.11%2B-3776ab">
  <img alt="License: MIT" src="https://img.shields.io/badge/license-MIT-2ea44f">
  <img alt="Databricks and Unity Catalog" src="https://img.shields.io/badge/Databricks-Unity%20Catalog-ff3621">
  <img alt="Azure Data Lake" src="https://img.shields.io/badge/Azure-Data%20Lake%20Gen2-0078d4">
  <img alt="Kubernetes Helm chart" src="https://img.shields.io/badge/Kubernetes-Helm%20chart-326ce5">
  <img alt="Any LLM" src="https://img.shields.io/badge/LLM-any%20provider-6f42c1">
</p>

# TimeSeries Harness (`tsh`)

**An agentic harness for supply chain planning that shows its work.** You ask a question in plain English. The agent
pulls the data, then checks and fixes it, and tests the forecasting models against a naive baseline. It reconciles the
hierarchy, sets inventory policy and recommends what to order. Every number in its answer is traced back to the tool
that produced it.

The language model plans and explains, and code computes every number. Anything that writes data or contacts a partner
waits for a person's approval, and every action is recorded in a tamper-evident audit trail.

<p align="center">
  <a href="https://github.com/arav7781/timeseries-harness/releases/download/v0.1.0/timeseries-harness-demo.mp4">
    <img src="docs/assets/demo-thumbnail.jpg" width="80%" alt="Watch the 1:37 demo: ask a question, see the answer built and checked, connect data and models, automate the loop, install it on Kubernetes">
  </a>
  <br>
  <sub>Click the image to watch the demo (MP4, 1:37). It is also attached to the <a href="https://github.com/arav7781/timeseries-harness/releases/tag/v0.1.0">v0.1.0 release</a>.</sub>
</p>

<p align="center">
  <a href="#quick-start">Quick start</a> ·
  <a href="#works-with-your-stack">Integrations</a> ·
  <a href="#run-it-on-your-cluster">Deploy</a> ·
  <a href="docs/README.md">Documentation</a> ·
  <a href="docs/cookbook/writing-a-plugin.md">Write a plugin</a>
</p>

---

## Why it is different

- **Every number is checked.** A numeric verifier compares each number in an answer with the tool outputs of that
  conversation. The answer gets a badge such as *130/133 numbers traced to tool output*, and any number that could not
  be traced is listed under it.
- **A person approves every write.** Tools are classed as `read`, `compute`, `write` or `external`. Writes and messages
  to partners stop for approval, and guardrails are enforced in code, so the model cannot talk its way past them. The
  audit trail is a hash chain, so later edits to it can be detected.
- **It works with your stack.** Data can come from Databricks with Unity Catalog, Azure Data Lake, S3, GCS, Snowflake,
  BigQuery, SQL databases or files. The model can be Claude, OpenAI, Azure OpenAI, Gemini, Vertex AI or Databricks
  Model Serving, a model behind a router, or one you host yourself.
- **It runs where your data is:** on a laptop, in one Docker container, on your own Kubernetes cluster (installed from
  the UI with Helm), or as scheduled Databricks Jobs.
- **Everything is a plugin.** Connectors, models, tools, agents, schedulers and incident sinks are all plugins that you
  can switch off, configure or replace. No part of the core is privileged.

![The agent's answer in the web UI: the steps it ran, then a chart of actual sales history](docs/assets/screenshots/agent-answer.jpg)

## What it does

| Area | What you get |
|---|---|
| **Data and lakehouse** | Loads files, cloud storage or warehouse tables, with schema mapping and validation. Delta Lake medallion layers (bronze → silver → gold) on local disk, ADLS or Databricks, with time travel and version diffs. |
| **Data quality** | Checks schema, time index, values, stockout censoring, units, lifecycle, master data, freshness and drift. Safe fixes write a new dataset version with lineage; the input is never modified. |
| **Forecasting** | Classifies demand (smooth, erratic, intermittent, lumpy) and backtests models over rolling origins against naive baselines. Builds a weighted ensemble with calibrated prediction intervals. |
| **Reconciliation** | Bottom-up, top-down, middle-out, OLS/WLS and MinT-shrink, with a holdout comparison of the methods. |
| **Inventory** | Safety stock, reorder point, order-up-to level and order quantities that respect MOQ and pack size. A Monte Carlo simulation checks the service level. |
| **What-if and cold start** | Demand shocks, price elasticity, promotions, lead-time and service-level changes. Forecasts new items from similar existing ones. |
| **Exceptions** | Anomalies, forecast bias and accuracy monitors, and inventory risks, collected in one prioritised work queue. |
| **Execution** | Trading partners and X12, EDIFACT, EPCIS and GS1 documents. PO drafting and checks, three-way invoice match, available-to-promise, supplier scorecards, disruption response, and cases with SLAs. |
| **Automation** | Scheduled jobs (playbooks, tools, agent requests or job code) that run here or as Databricks Jobs. A failed run opens an incident, which can be filed in Azure DevOps or sent to a webhook. |
| **Governance** | Approvals, guardrails, agent profiles with autonomy levels, a knowledge base of policies and SOPs, a model chosen per task, and the audit trail. |

There are 94 tools in all; [docs/tools.md](docs/tools.md) lists them by area.

## Quick start

```bash
git clone https://github.com/arav7781/timeseries-harness.git && cd timeseries-harness
uv sync --all-extras          # Python 3.12 recommended; a lighter install: uv sync --extra web --extra mcp
source .venv/bin/activate     # or put `uv run` before each command
tsh init                      # writes tsh.yaml and .env.example (an existing tsh.yaml is kept)
tsh doctor                    # checks plugins, model routes and connections
tsh demo                      # about 40 s: a weekly plan on the public M5 retail data plus a simulated B2B network
tsh serve --port 8765         # open http://127.0.0.1:8765, then Settings → Models → Add model
```

Then ask, for example:

- *How accurate is the forecast compared with a naive baseline? Show the leaderboard.*
- *What if demand in California rises 15%? Compare orders, safety stock and stockout risk.*
- *Supplier SUP2 is 4 weeks late: what is the impact and what do you recommend?*
- *Draft purchase orders from the plan and approve the clean ones.* (This one stops for your approval.)

To use your own data, attach a CSV, Parquet or Excel file in the chat, or add a connection under **Settings → Data
connections**. [Getting started](docs/getting-started.md) walks through both.

## Works with your stack

### Data

| Group | Sources | Sign-in |
|---|---|---|
| Lakehouse | **Databricks**: SQL warehouse and **Unity Catalog** (Delta tables, time travel, MERGE write-back) | Personal access token, service principal (OAuth M2M), Databricks CLI profile |
| Cloud storage | **Azure Data Lake Gen2** (Parquet, Delta, CSV), Amazon S3 (also MinIO and R2), Google Cloud Storage | ADLS: account key, SAS token, service principal, `az login`, managed identity |
| Warehouses | Snowflake, Google BigQuery, AWS Athena (read-only) | Snowflake: password, SSO or key pair; the others use the cloud's own credentials |
| Databases | PostgreSQL, MySQL / MariaDB, Azure SQL / Synapse / SQL Server, Amazon Redshift | User and password, or the cloud's credentials |
| Files | A local folder or share (CSV, Parquet, Excel, JSON), or a Delta Lake folder | — |

### On Databricks

- **Unity Catalog:** reads `catalog.schema.table`, with time travel and table history.
- **Write-back:** sends results back with `MERGE`, after approval.
- **Lakehouse:** the bronze, silver and gold layers can live in a Databricks catalog.
- **Jobs:** scheduled work can run as Databricks Jobs on serverless compute or a cluster. The harness uploads its own
  package to a Unity Catalog volume and reads secrets from a Databricks secret scope.
- **Models:** Databricks Model Serving can serve the agent's model.

### Models

| Group | Providers |
|---|---|
| Model labs | Anthropic Claude (native API), OpenAI, Google Gemini, Mistral, xAI, DeepSeek |
| Cloud platforms | Azure OpenAI / AI Foundry (API key or Entra ID), Google Vertex AI, Databricks Model Serving |
| Routers and fast inference | OpenRouter, Groq, Cerebras, Together, Fireworks, a LiteLLM proxy |
| Self-hosted | Ollama, vLLM / TGI / SGLang, LM Studio, any OpenAI-compatible endpoint |

Each task can have its own model, for example a strong model for reasoning and a fast, cheap one for extraction. When a
model is unavailable, its tasks fall back to the next model in the list. For setup, see
[Data connections](docs/connectors.md) and [Models](docs/models.md).

## Configure everything from the UI

Nothing has to be forked or edited by hand. **Settings** has a tab for each part:

| Data connections | Models |
|---|---|
| ![Settings → Data connections: Databricks, Azure Data Lake, S3, Snowflake and more](docs/assets/screenshots/connections.jpg) | ![Settings → Models: model providers grouped by kind](docs/assets/screenshots/models.jpg) |
| **Schedules and incidents** | **Deploy** |
| ![Settings → Schedules: a job waiting for approval, with Approve and Reject](docs/assets/screenshots/schedules.jpg) | ![Settings → Deploy: cluster checks and the install command](docs/assets/screenshots/deploy.jpg) |

Changes made in the UI are saved as ordinary config patches in `.tsh/settings.yaml`. Secrets are saved to
`.tsh/secrets.env`, which has mode 600 and is ignored by git. So the UI, the CLI and `tsh.yaml` can be used
interchangeably; see [Configuration](docs/configuration.md).

## Run it on your cluster

One container holds the agent, the API, the web UI and the scheduler. The repository includes a `Dockerfile` and a Helm
chart, so the harness can run inside your network on EKS, AKS, GKE, OpenShift or an on-premises cluster.

- **From the UI (Settings → Deploy):** choose a cluster from your kubeconfig.
  - **Check cluster** runs eight read-only checks, covering tools, access, nodes, permissions, namespace, storage, the
    Secret and the existing release.
  - **Install** shows the exact `helm` command and runs it after you confirm. It then follows the pod until the health
    check passes.
- **By hand:**

```bash
docker build -t registry.example.com/timeseries-harness:0.1.0 . && docker push registry.example.com/timeseries-harness:0.1.0
helm upgrade --install tsh src/tsharness/deploy/helm/timeseries-harness -n supply-chain --create-namespace \
  --set image.repository=registry.example.com/timeseries-harness --set image.tag=0.1.0
kubectl -n supply-chain port-forward svc/tsh-timeseries-harness 8765:8765     # then open http://localhost:8765
```

[Deploy](docs/deploy.md) covers the chart values, ingress, model keys in a Secret, and building behind a TLS-inspecting
proxy.

## How it works

```mermaid
flowchart LR
  U["You<br/>web UI · CLI · REST · MCP"] --> A["Agent loop<br/>plans, calls tools, explains"]
  L["Model adapters<br/>any provider, chosen per task"] --- A
  A -->|tool calls| P["Tool pipeline<br/>validate → policy → guardrails → run → audit"]
  P -. "write / external" .-> H{{"Approval by a person"}}
  P --> T["Deterministic tools<br/>data · quality · forecast · inventory · execution"]
  T <--> C["Connectors<br/>Databricks · ADLS · S3 · warehouses"]
  T --> S[("Artifacts<br/>Parquet and JSON, with lineage")]
  A --> V["Numeric verifier<br/>every number traced"]
```

- **Kernel:** each plugin declares the services it needs, and the loader applies the plugins in dependency order.
  Services live in one registry, events are typed, and every registration can be undone.
- **Tools:** a tool returns a short summary plus handles to the artifacts it wrote. The model never sees raw tables,
  and every artifact records where it came from.
- **Agents:** in the web UI, one copilot with every tool answers. From the CLI, an orchestrator can hand work to
  specialists: a data steward, a forecast scientist, an inventory planner, an analyst and a network operator. Each
  specialist sees only its own tools.
- **Playbooks:** the same tools in a fixed order. `tsh run weekly-forecast` needs no language model at all.

[Architecture](docs/architecture.md) explains each part.

## Interfaces

| Interface | Command | Notes |
|---|---|---|
| Web UI | `tsh serve` | Chat, Settings, live job status, approvals |
| CLI | `tsh --help` | `run`, `call`, `chat`, `llm`, `doctor`, `audit`, `plugins`, `tools` |
| REST + SSE | `tsh serve` | OpenAPI docs at `/docs`; live events at `/api/events` |
| MCP | `tsh mcp` | `claude mcp add tsh -- tsh mcp`. Write tools are hidden unless you pass `--allow-write`. |

See [Interfaces](docs/interfaces.md).

## Documentation

| Guide | What it covers |
|---|---|
| [Getting started](docs/getting-started.md) | Install, the demo, first questions, your own data |
| [Architecture](docs/architecture.md) | Kernel, plugins, tool pipeline, agent loop, verifier, artifacts |
| [Data connections](docs/connectors.md) | Databricks and Unity Catalog, ADLS, S3, GCS, warehouses, the lakehouse, write-back |
| [Models](docs/models.md) | Providers, a model per task, the CLI and the config |
| [Planning and forecasting](docs/planning.md) | Data quality, forecasting models, reconciliation, inventory, scenarios, playbooks |
| [Schedules and incidents](docs/scheduling-and-incidents.md) | Jobs here or on Databricks, incidents, Azure DevOps and webhook sinks |
| [Governance](docs/governance.md) | Approvals, guardrails, autonomy levels, the audit trail, the numeric verifier |
| [Deploy](docs/deploy.md) | Docker, Helm, Settings → Deploy, security defaults |
| [Configuration](docs/configuration.md) | `tsh.yaml`, profiles, patches, secrets |
| [Interfaces](docs/interfaces.md) | CLI, REST API, MCP |
| [Tools](docs/tools.md) | All 94 tools by area, with their risk class |
| [Write a plugin](docs/cookbook/writing-a-plugin.md) | Add a tool, a connector or a whole package of plugins |

## Status

This is version 0.1. Tests cover the core loop, the tools and the interfaces (`uv run pytest -q`). A scripted model
drives the agent during the tests, so they need no network. Interfaces may still change before 1.0. Issues and pull
requests are welcome; see [CONTRIBUTING.md](CONTRIBUTING.md).

## License and credits

The code is released under the [MIT License](LICENSE).

- **Design:** follows the plugin architecture of DeepSeek Harness.
- **Demo data:** the public M5 forecasting dataset.
- **Brand marks** for data sources and model providers come from [Simple Icons](https://simpleicons.org) (CC0) and
  [LobeHub Icons](https://github.com/lobehub/lobe-icons) (MIT; see [THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md)).
  The trademarks belong to their owners, and their use here does not imply endorsement.
- **Music in the demo video:** "Rising Tide (faster)" by Kevin MacLeod (incompetech.com), licensed under
  [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/).
