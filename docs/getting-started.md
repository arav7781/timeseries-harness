# Getting started

This page takes you from a fresh clone to a plan on your own data in about ten minutes.

## Requirements

- Python 3.11 or later. Python 3.12 is recommended, because it has the best wheel coverage for the forecasting
  libraries; the repository pins it in `.python-version`.
- [uv](https://docs.astral.sh/uv/) to install dependencies.
- An API key for a language model, or a local model through Ollama, vLLM or LM Studio. Playbooks and direct tool calls
  work without any model.

## Install

```bash
git clone https://github.com/arav7781/timeseries-harness.git
cd timeseries-harness
uv sync --all-extras
source .venv/bin/activate        # or put `uv run` before each tsh command
```

`--all-extras` installs every connector driver and model SDK, plus the experimental models, which bring in PyTorch.
`uv sync --extra all` installs the drivers and SDKs without the experimental models. To keep the install small, pick
only the extras you need:

| Extra | Adds |
|---|---|
| `web` | The web UI and REST API (`tsh serve`) |
| `mcp` | The MCP server (`tsh mcp`) |
| `anthropic` | The native Claude adapter |
| `databricks` | Databricks SQL and the Databricks Jobs backend |
| `azure` | Azure Data Lake, Entra ID sign-in, Azure SQL |
| `aws`, `gcp`, `snowflake`, `sql` | S3 and Athena; GCS and BigQuery; Snowflake; Postgres, MySQL, SQL Server and Redshift |
| `excel` | Excel files |
| `lightgbm` | LightGBM for the gradient-boosted model (scikit-learn's HistGradientBoosting is the fallback). On macOS it also needs `brew install libomp`. |
| `foundation`, `neural` | Experimental: a time-series foundation model (Chronos-2) and neural models |

For example: `uv sync --extra web --extra mcp --extra databricks --extra azure`. A data connection whose driver is
missing shows the exact install command in the UI. A driver installed while the server runs is picked up without a
restart.

## Create a project

```bash
tsh init          # writes tsh.yaml and .env.example; an existing tsh.yaml is kept
tsh doctor        # checks that plugins load, models are reachable and connections work
```

`tsh.yaml` selects a profile and holds your patches; see [Configuration](configuration.md). `.env.example` lists the
environment variables the default config reads. Copy it to `.env` and fill in what you use: `tsh.yaml` lists `.env`
under `env_files`, so it is loaded at start.

## Run the demo

```bash
tsh demo
```

The demo takes about 40 seconds. On the first run it downloads the public M5 forecasting dataset once, then builds a
weekly subset: food items in the California and Texas stores, with an item master and simulated inventory positions.
The demo checks and fixes the data, backtests the models and forecasts 8 weeks. It then reconciles the hierarchy and
sets inventory policy. Finally it simulates a B2B trading network on top of the plan, with suppliers, customers, X12
and EDIFACT documents, receipts and invoices.

- `tsh demo --dataset synthetic` uses generated data instead.
- `tsh demo --no-network` skips the trading network.
- Running the demo again starts the network fresh. The previous one is moved to `.tsh/archive/`, not deleted.

## Add a model and open the UI

```bash
tsh serve --port 8765
```

Open http://127.0.0.1:8765. Then open **Settings → Models**, choose a provider, fill in the form, and press **Test**.
The test sends one short prompt and lists the models at the endpoint. Save the model, and it works at once, with no
restart.

From the terminal instead:

```bash
tsh llm add claude -p anthropic      # asks for the key without showing it
tsh llm test claude
```

[Models](models.md) lists every provider and explains how to use a different model for each task.

## Ask questions

Each answer shows the steps the agent ran, the visuals it made, and a verification badge. Some questions to start with:

- *How accurate is the forecast compared with a naive baseline? Show the leaderboard.*
- *What if demand in California rises 15%? Compare orders, safety stock and stockout risk.*
- *What happens to safety stock if we raise the service level to 98%?*
- *Show the forecast for the item-store most at risk of stocking out.*
- *Supplier SUP2 is 4 weeks late: what is the impact and what do you recommend?*
- *Why are invoices on hold, and how much money is at risk?*
- *Draw our supply network: suppliers, us and customers, with the documents they exchange.*
- *Draft purchase orders from the plan and approve the clean ones.* This one stops for your approval.

## Use your own data

You have three ways to bring data in:

- **Attach a file in the chat.** Use the paperclip or drag and drop a CSV, Parquet or Excel file, then ask the agent to
  plan on it. The agent maps the columns (series keys, date, quantity, optional price or promotion columns) and says
  which mapping it used.
- **Add a connection.** Use **Settings → Data connections** for Databricks, Azure Data Lake, S3, Snowflake, a database
  and others. See [Data connections](connectors.md).
- **Run a playbook from the command line,** with no model:

  ```bash
  tsh run weekly-forecast -p source=data/sales.parquet -p 'id_cols=["store","item"]' \
    -p time_col=week -p target_col=units -p h=12
  ```

The data needs one row per series and period: one or more key columns, a date and a quantity. An item master (lead
times, costs, MOQ, pack sizes) and inventory positions are optional; with them, inventory policy uses your real
constraints. Pass them as `master_source` and `positions_source`.

## Next steps

- [Planning and forecasting](planning.md): what each step does and how to tune it.
- [Schedules and incidents](scheduling-and-incidents.md): run the weekly plan automatically.
- [Deploy](deploy.md): run the harness for your team on Kubernetes.
