"""Provider catalog for the settings UI: what each data source needs (fields, auth methods, drivers) and how a filled
form becomes a connector config.

The catalog is data, so the web UI renders every form from it and a plugin can add a provider with
``register_provider({...})`` next to ``ctx.connectors.register_kind``.
"""

from __future__ import annotations

import importlib
import importlib.util
from typing import Any

from tsharness.kernel.errors import ConnectorError


def F(key: str, label: str, *, type: str = "text", required: bool = False, secret: bool = False, placeholder: str = "",
      help: str = "", options: list[tuple[str, str]] | None = None, auth: list[str] | None = None, default: Any = None,
      advanced: bool = False) -> dict[str, Any]:
    f: dict[str, Any] = {"key": key, "label": label, "type": "password" if secret else type, "required": required,
                         "secret": secret, "placeholder": placeholder, "help": help, "advanced": advanced}
    if options:
        f["options"] = [{"value": v, "label": lab} for v, lab in options]
    if auth:
        f["auth"] = auth
    if default is not None:
        f["default"] = default
    return f


def _has(mod: str) -> bool:
    """``pkg``, ``pkg:attr`` (the module has that attribute) or ``a|b`` (either one will do)."""
    if "|" in mod:
        return any(_has(m) for m in mod.split("|"))
    try:
        if ":" in mod:
            m, attr = mod.split(":", 1)
            return hasattr(importlib.import_module(m), attr)
        return importlib.util.find_spec(mod) is not None
    except Exception:  # noqa: BLE001 - a missing parent package raises
        return False


AZ_AUTH = [("account_key", "Account key"), ("sas_token", "SAS token"), ("service_principal", "Service principal (Entra ID app)"),
           ("azure_cli", "Azure CLI (az login)"), ("managed_identity", "Managed identity")]

PROVIDERS: list[dict[str, Any]] = [
    {
        "id": "adls", "kind": "adls", "label": "Azure Data Lake Gen2", "group": "Cloud storage", "badge": "ADLS", "color": "#0078d4",
        "summary": "Files, partitioned Parquet and Delta tables in an Azure storage account.",
        "requires": [["pyarrow.fs:AzureFileSystem", "core (pyarrow ≥ 16)"], ["deltalake", "core"]],
        "paste": "abfss",
        "fields": [
            F("account_name", "Storage account", required=True, placeholder="mystorageacct", help="Name only, without .dfs.core.windows.net"),
            F("container", "Container", required=True, placeholder="raw", help="File system / container"),
            F("path", "Folder", placeholder="supply-chain/sales", help="Optional folder inside the container"),
            F("auth", "Authentication", type="select", required=True, options=AZ_AUTH, default="account_key"),
            F("account_key", "Account key", secret=True, required=True, auth=["account_key"], help="Storage account → Access keys"),
            F("sas_token", "SAS token", secret=True, required=True, auth=["sas_token"], placeholder="sv=2024-…&sig=…",
              help="Needs read + list (and write for write-back)"),
            F("tenant_id", "Tenant ID", required=True, auth=["service_principal"], placeholder="00000000-0000-…"),
            F("client_id", "Client ID", required=True, auth=["service_principal"], placeholder="Application (client) ID"),
            F("client_secret", "Client secret", secret=True, required=True, auth=["service_principal"],
              help="Give the app the Storage Blob Data Reader role (Contributor for write-back)"),
            F("client_id", "Identity client ID", auth=["managed_identity"], help="Only for a user-assigned identity"),
            F("local_root", "Local emulation folder", advanced=True,
              help="Testing only: read a local folder laid out like the account (<folder>/<container>/…) instead of Azure"),
        ],
    },
    {
        "id": "s3", "kind": "files", "label": "Amazon S3", "group": "Cloud storage", "badge": "S3", "color": "#e25444",
        "summary": "CSV / Parquet files and partitioned datasets in a bucket (also MinIO, R2).",
        "requires": [["s3fs", "uv pip install s3fs"]],
        "fields": [
            F("bucket", "Bucket", required=True, placeholder="my-bucket"),
            F("prefix", "Prefix", placeholder="exports/sales"),
            F("region", "Region", placeholder="us-east-1"),
            F("auth", "Authentication", type="select", required=True, default="default",
              options=[("default", "AWS default chain (profile, env, IAM role)"), ("access_key", "Access key")]),
            F("profile", "Profile", auth=["default"], placeholder="default"),
            F("aws_access_key_id", "Access key ID", required=True, auth=["access_key"]),
            F("aws_secret_access_key", "Secret access key", secret=True, required=True, auth=["access_key"]),
            F("endpoint_url", "Endpoint URL", advanced=True, placeholder="https://minio.local:9000", help="S3-compatible stores only"),
        ],
    },
    {
        "id": "gcs", "kind": "files", "label": "Google Cloud Storage", "group": "Cloud storage", "badge": "GCS", "color": "#4285f4",
        "summary": "Files and partitioned datasets in a GCS bucket.",
        "requires": [["gcsfs", "uv pip install gcsfs"]],
        "fields": [
            F("bucket", "Bucket", required=True), F("prefix", "Prefix"), F("project", "Project ID"),
            F("auth", "Authentication", type="select", required=True, default="default",
              options=[("default", "Application default credentials (gcloud)"), ("service_account", "Service-account key file")]),
            F("token", "Key file path", required=True, auth=["service_account"], placeholder="/secure/sa.json"),
        ],
    },
    {
        "id": "local", "kind": "files", "label": "Local folder", "group": "Files", "badge": "DIR", "color": "#475467",
        "summary": "A folder on this machine or a mounted share: CSV, Parquet, Excel, JSON.",
        "requires": [],
        "fields": [F("root", "Folder path", required=True, placeholder="data/exports", help="Relative paths start at the project folder")],
    },
    {
        "id": "delta", "kind": "delta", "label": "Delta Lake folder", "group": "Files", "badge": "Δ", "color": "#00add4",
        "summary": "Delta tables on local disk or a mount: time travel, MERGE, history.",
        "requires": [["deltalake", "core"]],
        "fields": [F("root", "Lake root", required=True, placeholder="lakehouse")],
    },
    {
        "id": "databricks", "kind": "databricks", "label": "Databricks", "group": "Lakehouse & warehouses", "badge": "DBX", "color": "#ff3621",
        "summary": "SQL warehouse + Unity Catalog: Delta tables, time travel, MERGE write-back.",
        "requires": [["databricks.sql", "uv pip install databricks-sql-connector databricks-sdk"]],
        "fields": [
            F("server_hostname", "Server hostname", required=True, placeholder="adb-123456789.12.azuredatabricks.net"),
            F("http_path", "HTTP path", required=True, placeholder="/sql/1.0/warehouses/abc123"),
            F("auth", "Authentication", type="select", required=True, default="pat",
              options=[("pat", "Personal access token"), ("oauth_m2m", "Service principal (OAuth M2M)"), ("profile", "Databricks CLI profile")]),
            F("access_token", "Access token", secret=True, required=True, auth=["pat"], placeholder="dapi…"),
            F("client_id", "Client ID", required=True, auth=["oauth_m2m"]),
            F("client_secret", "Client secret", secret=True, required=True, auth=["oauth_m2m"]),
            F("profile", "Profile", required=True, auth=["profile"], placeholder="DEFAULT"),
            F("catalog", "Catalog", placeholder="main"), F("schema", "Schema", placeholder="supply_chain"),
        ],
    },
    {
        "id": "snowflake", "kind": "snowflake", "label": "Snowflake", "group": "Lakehouse & warehouses", "badge": "SF", "color": "#29b5e8",
        "summary": "Snowflake warehouse: SQL reads, write_pandas, MERGE, time travel.",
        "requires": [["snowflake.connector", "uv pip install 'snowflake-connector-python[pandas]'"]],
        "fields": [
            F("account", "Account", required=True, placeholder="xy12345.west-europe.azure"), F("user", "User", required=True),
            F("auth", "Authentication", type="select", required=True, default="password",
              options=[("password", "Password"), ("externalbrowser", "SSO (opens a browser)"), ("key_pair", "Key pair")]),
            F("password", "Password", secret=True, required=True, auth=["password"]),
            F("private_key_file", "Private key file", required=True, auth=["key_pair"]),
            F("warehouse", "Warehouse"), F("database", "Database"), F("schema", "Schema"), F("role", "Role", advanced=True),
        ],
    },
    {
        "id": "bigquery", "kind": "bigquery", "label": "Google BigQuery", "group": "Lakehouse & warehouses", "badge": "BQ", "color": "#669df6",
        "summary": "BigQuery datasets with application-default credentials.",
        "requires": [["google.cloud.bigquery", "uv pip install google-cloud-bigquery db-dtypes"]],
        "fields": [F("project", "Project ID", required=True), F("dataset", "Dataset"), F("location", "Location", placeholder="EU")],
    },
    {
        "id": "athena", "kind": "athena", "label": "AWS Athena", "group": "Lakehouse & warehouses", "badge": "ATH", "color": "#8c4fff",
        "summary": "Glue catalog tables over S3 (read-only).",
        "requires": [["pyathena", "uv pip install pyathena"]],
        "fields": [F("s3_staging_dir", "Query results location", required=True, placeholder="s3://my-athena-results/"),
                   F("region_name", "Region", placeholder="eu-west-1"), F("work_group", "Workgroup"),
                   F("schema_name", "Database", default="default"), F("profile_name", "AWS profile", advanced=True)],
    },
    {
        "id": "postgres", "kind": "postgres", "label": "PostgreSQL", "group": "Databases", "badge": "PG", "color": "#336791",
        "summary": "Postgres (also Azure Database for PostgreSQL, Aurora, Supabase).",
        "requires": [["sqlalchemy", "uv pip install sqlalchemy"], ["psycopg", "uv pip install 'psycopg[binary]'"]],
        "fields": [F("host", "Host", required=True), F("port", "Port", type="number", default=5432), F("database", "Database", required=True),
                   F("username", "User", required=True), F("password", "Password", secret=True), F("schema", "Schema", placeholder="public"),
                   F("sslmode", "SSL", type="select", default="prefer", options=[("prefer", "prefer"), ("require", "require"), ("disable", "disable")], advanced=True)],
    },
    {
        "id": "mysql", "kind": "mysql", "label": "MySQL / MariaDB", "group": "Databases", "badge": "MY", "color": "#00758f",
        "summary": "MySQL, MariaDB, Azure Database for MySQL.",
        "requires": [["sqlalchemy", "uv pip install sqlalchemy"], ["pymysql", "uv pip install pymysql"]],
        "fields": [F("host", "Host", required=True), F("port", "Port", type="number", default=3306), F("database", "Database", required=True),
                   F("username", "User", required=True), F("password", "Password", secret=True)],
    },
    {
        "id": "mssql", "kind": "mssql", "label": "Azure SQL / Synapse / SQL Server", "group": "Databases", "badge": "SQL", "color": "#a4373a",
        "summary": "Azure SQL Database, Synapse dedicated pools and SQL Server.",
        "requires": [["sqlalchemy", "uv pip install sqlalchemy"], ["pymssql|pyodbc", "uv pip install pymssql"]],
        "fields": [F("host", "Server", required=True, placeholder="myserver.database.windows.net"), F("port", "Port", type="number", default=1433),
                   F("database", "Database", required=True), F("username", "User", required=True), F("password", "Password", secret=True),
                   F("schema", "Schema", placeholder="dbo"),
                   F("odbc_driver", "ODBC driver", default="ODBC Driver 18 for SQL Server", advanced=True,
                     help="Used when pyodbc and this driver are installed (needed for some Entra ID setups); otherwise pymssql connects")],
    },
    {
        "id": "redshift", "kind": "redshift", "label": "Amazon Redshift", "group": "Databases", "badge": "RS", "color": "#205b98",
        "summary": "Redshift clusters and serverless workgroups.",
        "requires": [["sqlalchemy", "uv pip install sqlalchemy"], ["psycopg", "uv pip install 'psycopg[binary]'"]],
        "fields": [F("host", "Endpoint", required=True), F("port", "Port", type="number", default=5439), F("database", "Database", required=True),
                   F("username", "User", required=True), F("password", "Password", secret=True), F("schema", "Schema", placeholder="public")],
    },
]


def register_provider(spec: dict[str, Any]) -> None:
    PROVIDERS[:] = [p for p in PROVIDERS if p["id"] != spec["id"]] + [spec]


def provider(pid: str) -> dict[str, Any]:
    for p in PROVIDERS:
        if p["id"] == pid:
            return p
    raise ConnectorError(f"unknown provider '{pid}' (available: {', '.join(p['id'] for p in PROVIDERS)})", code="UNKNOWN_PROVIDER")


def driver_status(spec: dict[str, Any]) -> dict[str, Any]:
    missing = [(m, hint) for m, hint in spec.get("requires", []) if not _has(m)]
    pip, other = [], []
    for _, h in missing:  # one `uv pip install a b` for every pip hint (additive: it never removes other drivers)
        bucket, item = (pip, h.removeprefix("uv pip install ")) if h.startswith("uv pip install ") else (other, h)
        if item not in bucket:
            bucket.append(item)
    hints = ([f"uv pip install {' '.join(pip)}"] if pip else []) + other
    return {"installed": not missing, "missing": [m.split(":")[0].replace("|", " or ") for m, _ in missing], "install": " ; ".join(hints)}


def catalog() -> list[dict[str, Any]]:
    importlib.invalidate_caches()  # a driver installed while the server runs is found without a restart
    return [{**p, "driver": driver_status(p)} for p in PROVIDERS]


def odbc_ready(driver: str) -> bool:
    """pyodbc imports (it needs unixODBC) and the named Microsoft ODBC driver is registered."""
    try:
        import pyodbc  # type: ignore[import-not-found]

        return driver in pyodbc.drivers()
    except Exception:  # noqa: BLE001 - missing module or missing libodbc
        return False


def secret_keys(spec: dict[str, Any]) -> set[str]:
    return {f["key"] for f in spec["fields"] if f.get("secret")}


def active_fields(spec: dict[str, Any], values: dict[str, Any]) -> list[dict[str, Any]]:
    """Fields that apply to the chosen auth method (later duplicates of a key win only when they apply)."""
    auth = values.get("auth") or next((f.get("default") for f in spec["fields"] if f["key"] == "auth"), None)
    return [f for f in spec["fields"] if not f.get("auth") or auth in f["auth"]]


def check_values(spec: dict[str, Any], values: dict[str, Any]) -> list[str]:
    errs = []
    for f in active_fields(spec, values):
        v = values.get(f["key"])
        if f["required"] and (v is None or str(v).strip() == ""):
            errs.append(f"{f['label']} is required")
    return errs


def build_config(spec: dict[str, Any], values: dict[str, Any]) -> dict[str, Any]:
    """Form values -> {kind, ...connector config}. Secret values may already be ``${env:...}`` references."""
    keys = {f["key"] for f in active_fields(spec, values)}
    v = {k: (str(x).strip() if isinstance(x, str) else x) for k, x in values.items()
         if k in keys and x not in (None, "")}
    pid, kind = spec["id"], spec["kind"]
    if pid == "adls":
        return {"kind": kind, **v}
    if pid == "s3":
        so: dict[str, Any] = {}
        if v.get("auth") == "access_key":
            so.update(key=v.get("aws_access_key_id"), secret=v.get("aws_secret_access_key"))
        elif v.get("profile"):
            so["profile"] = v["profile"]
        ck = {k: x for k, x in {"region_name": v.get("region"), "endpoint_url": v.get("endpoint_url")}.items() if x}
        if ck:
            so["client_kwargs"] = ck
        root = "s3://" + "/".join(x.strip("/") for x in (v["bucket"], v.get("prefix", "")) if x)
        return {"kind": kind, "root": root, "storage_options": so}
    if pid == "gcs":
        so = {k: x for k, x in {"project": v.get("project"), "token": v.get("token")}.items() if x}
        root = "gs://" + "/".join(x.strip("/") for x in (v["bucket"], v.get("prefix", "")) if x)
        return {"kind": kind, "root": root, "storage_options": so}
    if pid in ("local", "delta"):
        return {"kind": kind, "root": v["root"]}
    if pid == "databricks":
        return {"kind": kind, **{k: x for k, x in v.items() if k != "auth"}}
    if pid == "snowflake":
        out = {k: x for k, x in v.items() if k != "auth"}
        if v.get("auth") == "externalbrowser":
            out["authenticator"] = "externalbrowser"
        return {"kind": kind, **out}
    if pid in ("bigquery", "athena"):
        return {"kind": kind, **v}
    if pid in ("postgres", "mysql", "mssql", "redshift"):
        odbc = v.get("odbc_driver") or "ODBC Driver 18 for SQL Server"
        use_odbc = pid == "mssql" and odbc_ready(odbc)  # else pymssql, which bundles its own TDS client
        driver = {"postgres": "postgresql+psycopg", "redshift": "postgresql+psycopg", "mysql": "mysql+pymysql",
                  "mssql": "mssql+pyodbc" if use_odbc else "mssql+pymssql"}[pid]
        query: dict[str, str] = {}
        if pid in ("postgres", "redshift"):
            query["sslmode"] = v.get("sslmode") or ("require" if pid == "redshift" else "prefer")
        if use_odbc:
            query.update(driver=odbc, Encrypt="yes")
        out = {"kind": kind, "drivername": driver, "host": v.get("host"), "port": v.get("port"), "database": v.get("database"),
               "username": v.get("username"), "password": v.get("password"), "query": query}
        if v.get("schema"):
            out["schema"] = v["schema"]
        return {k: x for k, x in out.items() if x not in (None, "")}
    # third-party providers: values are the connector kwargs
    return {"kind": kind, **v}
