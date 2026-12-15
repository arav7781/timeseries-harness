# TimeSeries Harness documentation

TimeSeries Harness (`tsh`) is an agentic harness for supply chain planning and execution. If you are new to it, start
with [Getting started](getting-started.md), then read [Architecture](architecture.md) for how the parts fit.

## Use it

| Page | What it covers |
|---|---|
| [Getting started](getting-started.md) | Install, the demo, first questions, your own data |
| [Data connections](connectors.md) | Databricks and Unity Catalog, Azure Data Lake, S3, GCS, warehouses, databases, the lakehouse, write-back |
| [Models](models.md) | Model providers, a model per task, fallback, the `tsh llm` commands |
| [Planning and forecasting](planning.md) | Data quality, forecasting, reconciliation, inventory, scenarios, exceptions, playbooks |
| [Schedules and incidents](scheduling-and-incidents.md) | Recurring jobs here or as Databricks Jobs, incidents, Azure DevOps and webhook sinks |
| [Governance](governance.md) | Approvals, guardrails, agent profiles and autonomy, the audit trail, the numeric verifier |

## Run it

| Page | What it covers |
|---|---|
| [Deploy](deploy.md) | The Docker image, the Helm chart, Settings → Deploy, security defaults |
| [Configuration](configuration.md) | `tsh.yaml`, profiles and bundles, patches, secrets, the `.tsh` folder |
| [Interfaces](interfaces.md) | The CLI, the REST API with live events, the MCP server |

## Reference and extending

| Page | What it covers |
|---|---|
| [Architecture](architecture.md) | Kernel, plugins, tool pipeline, agent loop, artifacts, verifier |
| [Tools](tools.md) | All 94 tools by area, with their risk class |
| [Write a plugin](cookbook/writing-a-plugin.md) | Add a tool, a connector, or a package of plugins that installs with pip |

`PLAN.md` holds the original design notes.
