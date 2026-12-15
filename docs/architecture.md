# Architecture

TimeSeries Harness has a small kernel, and everything else is a plugin on top of it. The language model decides what
to do and explains the result, while deterministic tools do the work. Every tool call passes through one guarded
pipeline, and every number in an answer is checked against tool output.

```mermaid
flowchart TB
  subgraph Interfaces
    W[Web UI] --- R[REST + SSE] --- C[CLI] --- M[MCP server]
  end
  Interfaces --> AG
  subgraph Core["Core plugins"]
    AG[Agent loop and subagents] --> TP[Tool registry and pipeline]
    AG --> SL[(Session log)]
    AG --> NV[Numeric verifier]
    TP --> AP[Approvals and guardrails]
    TP --> AU[(Audit trail)]
    TP --> AR[(Artifact store)]
  end
  LLM[Model adapters and router] --- AG
  subgraph Domain["Domain plugins"]
    D1[Connectors and lakehouse] --- D2[Data quality] --- D3[Forecasting and reconciliation]
    D4[Inventory and scenarios] --- D5[Exceptions] --- D6[Trading network]
    D7[Scheduler and incidents] --- D8[Governance and knowledge]
  end
  TP --> Domain
  K[Kernel: context, plugins, events, loader, config] -.-> Core
  K -.-> Domain
```

## The kernel

The kernel lives in `src/tsharness/kernel/` and has five parts.

- **Context** (`context.py`): a registry of services under stable keys, such as `ctx.tools`, `ctx.artifacts`,
  `ctx.llm` and `ctx.connectors`. `ctx.provide(key, service)` returns a disposer, and `ctx.track(disposer)` ties a
  registration to the plugin that made it.
- **Plugins** (`plugin.py`): a plugin has a `name`, the services it needs (`inject`), the services it can use if
  present (`optional`), an optional pydantic `Config` model, and `apply(ctx, config)`. A plain function decorated with
  `@plugin(...)` works too.
- **Events** (`events.py`): listeners are registered by event name, and each event runs in one of five modes:
  - `emit` calls every listener and ignores the results;
  - `serial` awaits each listener in turn and passes errors on;
  - `parallel` runs the listeners concurrently and collects their results;
  - `bail` stops at the first listener that returns a result;
  - `waterfall` is a middleware chain, in which a listener may rewrite the payload or short-circuit.
- **Effects** (`effects.py`): every registration returns a disposer, so a plugin can be unloaded or reloaded cleanly.
- **Loader** (`loader.py`): builds the harness in four steps.
  1. A profile names a list of bundles.
  2. Each bundle is a list of plugin rows `{id, use, config, disabled}`.
  3. Patch rows from `tsh.yaml`, then from `.tsh/settings.yaml`, then any passed in code, are merged by `id`.
  4. A row is applied once every service it injects exists, so the load order follows from the declared needs.

  [Configuration](configuration.md) covers the files involved.

## Tools and the pipeline

A tool is a function with a pydantic argument model, a risk class and a description. It returns a `ToolResult`: a
compact JSON summary for the model, and the handles of the artifacts it wrote. The model never receives raw tables.

| Risk | Meaning | Default policy |
|---|---|---|
| `read` | Reads data or metadata, with no side effects | Allowed |
| `compute` | Computes new artifacts and never changes its inputs | Allowed |
| `write` | Writes outside the harness: warehouse write-back, gold tables, approvals, schedules | Asks a person |
| `external` | Talks to people or systems outside: sends documents to partners | Asks a person |

A tool with the `destructive` tag also asks for approval, whatever its risk class.

Every call goes through the same pipeline in `core/tools/registry.py`:

```
offered to this agent? → validate arguments → policy decision → guardrails (tools/guard)
  → approval if needed → tools/pre-execute → run (with a timeout) → tools/post-execute → tool/result → audit
```

- **Offered:** a call to a tool that was not offered in the current step fails with `UNKNOWN_TOOL`.
- **Guardrails:** a guard can deny a call or turn an allowed call into a request for approval. It can never allow a
  call that the policy denies, and an escalation by a guard always needs a person, even in `auto_approve` mode.
- **Post-execute:** a waterfall, so listeners can rewrite the result.
- **Secrets:** known secret values are redacted from tool results. The audit trail stores hashes of the arguments and
  results, not the values themselves.
- **Approval:** a request goes to whichever interface is attached: a CLI prompt, a card in the web UI, or the REST
  endpoint `/api/approvals`.

## Artifacts and lineage

Tools write their outputs to the artifact store (`.tsh/artifacts/`). Tables are stored as Parquet, and other outputs as
JSON or text. Each artifact has a handle such as `ds_…` for a dataset, `fc_…` for a forecast or `bt_…` for a backtest.
Its metadata records the parent handles, the parameters and the session that made it.

- **Lineage:** `artifact_lineage` follows those links back to the raw source.
- **Reproducible handles:** the handle includes a hash of the content and parameters, so running the same input again
  gives the same handle.

## Agents

An agent is a Markdown file with frontmatter, in `src/tsharness/agents/definitions/`:

```markdown
---
name: inventory-planner
description: Turns forecasts into safety stock, reorder points and orders; runs what-if scenarios and cold starts.
tools: [compute_inventory_policy, simulate_service_level, run_scenario, estimate_price_elasticity, ...]
max_steps: 20
---
You are the Inventory Planner. ...
```

| Agent | Role |
|---|---|
| `copilot` | The agent behind the web UI: one generalist with every tool except `delegate`. Also the default for scheduled agent requests. |
| `orchestrator` | The default for `tsh chat`: plans the work, delegates to specialists and writes the final answer |
| `data-steward` | Connects, profiles, checks and fixes data, and publishes the clean dataset |
| `forecast-scientist` | Classifies demand, backtests, forecasts and reconciles |
| `inventory-planner` | Safety stock, reorder points, orders, scenarios and cold start |
| `analyst` | Exceptions, charts, narrative and reports |
| `network-operator` | Partners, documents, purchase orders, invoices, promises, disruptions and cases |

The orchestrator calls `delegate`, which runs a specialist in a child session with only its own tools, then returns
the specialist's answer and artifact handles. Delegation is limited to two levels deep by default.

**Skills** are Markdown playbooks in `src/tsharness/skills/` that an agent loads on demand with `load_skill`:
`weekly-demand-review`, `new-product-launch`, `promo-planning`, `data-incident`, `supplier-disruption`,
`invoice-exceptions` and `suspect-product`. To add your own agents, put their files in a folder and list it in the
agent config under `definitions_dirs`.

## The agent loop

A *step* is one request to the model plus the tool calls it makes, and a *turn* is a series of steps that ends with an
answer. The loop works as follows.

- **History:** the session log is append-only (`.tsh/sessions/`), and the messages sent to the model are derived from
  it. Anything the model sees is in the log.
- **Parallel calls:** tool calls marked `concurrency_safe` run in parallel.
- **Compaction:** when the context passes `max_context_tokens` (48,000 by default), older tool results are summarised
  into a compaction event. Artifact handles survive compaction, so no result is lost.
- **Retries:** a model error marked as retryable, such as a timeout or a rate limit, is retried (twice by default).

## The numeric verifier

When the agent writes its final answer, `core/verify/numeric_verifier.py` extracts every number from it. It then looks
for each number in the tool results of that session.

- **Tolerance:** a number counts as traced when it matches a tool output within 0.5%, or within the rounding of the
  number as written.
- **Small numbers:** numbers below 12 are skipped, because they are usually counts or ordinals.
- **Strict mode:** if a number cannot be traced and `strict_numbers` is on (the default), the agent is told which
  numbers failed and asked to rewrite the answer using only traced numbers.
- **Result:** the answer carries a badge with the count of traced numbers, and lists any that remain untraced.

## Model adapters

Every model provider is an adapter with one streaming interface: text, reasoning, tool-call fragments, usage and a
finish reason. Errors are normalised to codes such as `CONTEXT_WINDOW_EXCEEDED`, `TIMEOUT`, `RATE_LIMIT` and
`EMPTY_RESPONSE`.

- **OpenAI-compatible adapter:** covers most providers.
- **Native Claude adapter:** used for Anthropic.
- **Scripted adapter:** replays fixed tool calls, for tests and offline demos.
- **Router:** an agent asks for a task class, such as `reasoning` or `extract`, and the router picks the model. See
  [Models](models.md).

## Where state lives

| Path | What is in it |
|---|---|
| `.tsh/sessions/` | Conversations, one append-only log each |
| `.tsh/artifacts/` | Datasets, forecasts, policies, reports and their metadata |
| `.tsh/governance/` | `audit.jsonl` (the hash-chained audit trail), agent profiles, trust metrics |
| `.tsh/scheduler/` | Jobs, run history and incidents |
| `.tsh/settings.yaml`, `.tsh/secrets.env` | Changes made in the UI, and secrets (mode 600) |
| `lakehouse/` | The local Delta Lake medallion layers, unless the lakehouse uses a remote connection |
