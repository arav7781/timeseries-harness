# Data connections

A connection is a named link to a source: a Databricks workspace, a data lake container, a warehouse, a database or a
folder. You can add one in **Settings → Data connections** or in `tsh.yaml`. Each form can test, browse and preview the
source, map its columns to the planning schema, and validate it before you save.

## Supported sources

| Source | Kind | Sign-in | Notes |
|---|---|---|---|
| **Databricks** | `databricks` | Personal access token; service principal (OAuth M2M); Databricks CLI profile | SQL warehouse with Unity Catalog. Delta tables, time travel, table history, `MERGE` write-back. |
| **Azure Data Lake Gen2** | `adls` | Account key; SAS token; service principal (Entra ID app); Azure CLI (`az login`); managed identity | Files, partitioned Parquet and Delta tables in a storage account |
| Amazon S3 | `files` | AWS default chain (profile, environment, IAM role); access key | Also S3-compatible stores such as MinIO and Cloudflare R2 |
| Google Cloud Storage | `files` | Application default credentials (gcloud); service-account key file | |
| Delta Lake folder | `delta` | The folder's own storage sign-in | Time travel, `MERGE` and history on any local or cloud path |
| Local folder | `files` | — | CSV, Parquet, Excel and JSON on disk or a mounted share |
| Snowflake | `snowflake` | Password; SSO (external browser); key pair | |
| Google BigQuery | `bigquery` | Application default credentials | |
| AWS Athena | `athena` | AWS default chain | Read-only |
| PostgreSQL | `postgres` | User and password | |
| MySQL / MariaDB | `mysql` | User and password | |
| Azure SQL / Synapse / SQL Server | `mssql` | User and password | |
| Amazon Redshift | `redshift` | User and password | |

Drivers are optional extras. Install all of them with `uv sync --all-extras`, or install one group, such as
`uv sync --extra databricks --extra azure`. If a driver is missing, the form says so and shows the exact install command.

## Databricks and Unity Catalog

A Databricks connection points at a SQL warehouse. You need three settings:

- **Server hostname:** for example `adb-1234567890123456.7.azuredatabricks.net`.
- **HTTP path:** from the warehouse's *Connection details* tab, for example `/sql/1.0/warehouses/abc123`.
- **Sign-in:**
  - a personal access token;
  - a service principal with OAuth machine-to-machine credentials, which is better for production;
  - a profile from your Databricks CLI configuration.

Optionally, set a default **catalog** and **schema**.

With the connection in place, you can do the following:

- **Browse and query:** browse catalogs, schemas and tables, and read any table by its three-part name, for example
  `main.supply_chain.sales`. Queries are read-only; see [Reading data](#reading-data).
- **Time travel:** read a table as it was at an earlier version (`version`) or point in time (`timestamp`). Use
  `table_history` to see every version with its operation (`WRITE`, `MERGE`, …) and metrics.
- **Write back:** write forecasts, inventory policies or any other artifact back to a Unity Catalog table with `MERGE`
  on the keys you choose. This needs approval; see [Writing back](#writing-back).
- **Lakehouse:** host the medallion layers in the catalog, as the schemas `tsh_bronze`, `tsh_silver` and `tsh_gold`.
- **Jobs:** run scheduled jobs as Databricks Jobs. See [Schedules and incidents](scheduling-and-incidents.md).
- **Models:** use Databricks Model Serving as the agent's model. See [Models](models.md).

In `tsh.yaml`:

```yaml
patch:
  - id: connectors
    config:
      connections:
        warehouse:
          kind: databricks
          server_hostname: ${env:DATABRICKS_HOST}
          http_path: ${env:DATABRICKS_HTTP_PATH}
          access_token: ${env:DATABRICKS_TOKEN}
          catalog: main
          schema: supply_chain
```

## Azure Data Lake Storage Gen2

An ADLS connection needs the storage account name (without `.dfs.core.windows.net`) and the container. A folder inside
the container is optional. Choose one of five ways to sign in:

| Method | When to use it |
|---|---|
| Account key | Quick tests. The key gives full access to the account. |
| SAS token | Access limited in scope and time. It needs read and list, plus write for write-back. |
| Service principal | Production: an Entra ID app with a tenant ID, client ID and client secret |
| Azure CLI | Your own `az login` on a laptop |
| Managed identity | The harness runs in Azure (AKS, a VM, Container Apps) with an identity that has access |

Paste an `abfss://container@account.dfs.core.windows.net/path` URL into the form, and it fills in the fields.

To keep the planning data in Delta tables on ADLS, use a `delta` connection whose root is an `abfss://` path:

```yaml
patch:
  - id: connectors
    config:
      connections:
        lake:
          kind: delta
          root: abfss://lake@mystorageacct.dfs.core.windows.net/planning
          storage_options: {azure_storage_account_name: mystorageacct}
```

## Reading data

The agent reads through connections with a few tools:

- `list_connections`, `test_connection`, `browse_connection` and `describe_object` explore what is there.
- `query_connection` reads a table, a file path or a `SELECT` statement into a table artifact.
  - The SQL is parsed and must be read-only: `SELECT` or `WITH` only.
  - Reads are limited to 100,000 rows by default, and to at most 5,000,000.
  - `version` and `timestamp` give time travel on Delta and Databricks.
  - `filters` push simple conditions down to the source.
- `load_dataset` loads time series from a file, cloud URI or connection, and maps the columns to the planning schema:
  series keys, date, quantity and optional price or promotion columns.

## Writing back

`write_back` writes an artifact to a table or path in four modes:

| Mode | Effect |
|---|---|
| `append` | Adds the rows |
| `overwrite` | Replaces the table |
| `merge` | Upserts on `keys` (Delta and Databricks) |
| `replace_where` | Replaces the rows that match `predicate`, for example `run_id = 'run_1'` |

`write_back` has the `write` risk class, so it always asks for approval unless the policy says otherwise. Read-only
sources such as Athena refuse writes. See [Governance](governance.md).

## The medallion lakehouse

The lakehouse keeps planning data in three layers:

| Layer | What it holds |
|---|---|
| **Bronze** | Raw data exactly as received, with ingestion metadata (`lake_ingest_bronze`) |
| **Silver** | Parsed and validated data (`lake_build_silver`). Rows that cannot be trusted go to a quarantine table with a reason. Duplicates and restated history resolve latest-wins, structural fixes are applied, and the result is merged into a versioned table. |
| **Gold** | Planning outputs from each run, stamped with the run ID (`lake_publish_gold`): forecasts at every hierarchy level, inventory policy, forecast accuracy, the data-quality scorecard and exceptions |

By default the lakehouse is a local Delta Lake in `lakehouse/` inside the project. To put it on a connection instead,
set `connection`:

```yaml
patch:
  - id: lakehouse
    config:
      connection: warehouse        # a databricks, delta or files connection
      gold_requires_approval: true # the default: publishing to gold asks first
```

`lake_overview`, `lake_history`, `lake_diff` and `lake_read` show the tables and their versions, compare two versions,
and read any layer at any version. The `medallion_refresh` playbook runs bronze → silver → plan → gold in one go; see
[Planning and forecasting](planning.md#playbooks).

## Secrets

Secret fields, such as tokens, keys and passwords, are saved to `.tsh/secrets.env` (mode 600, ignored by git) and
referenced from the config as `${env:NAME}`. The API never returns them, and they are redacted from logs and tool
output. In `tsh.yaml`, keep secrets in environment variables or a `.env` file listed under `env_files`.
