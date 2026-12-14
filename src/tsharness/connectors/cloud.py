"""Cloud warehouse connectors: Databricks (Unity Catalog / Delta), Snowflake, BigQuery, Athena.

Credentials come from each platform's normal chain or ``${env:...}`` references in tsh.yaml, never from the LLM.
Writes (append / overwrite / replace-where / MERGE) go through a staging table so the target changes atomically.
"""

from __future__ import annotations

import io
import uuid
from collections.abc import Callable
from datetime import date, datetime
from typing import Any

import numpy as np
import pandas as pd

from tsharness.connectors.base import Connector, ensure_read_only, looks_like_sql, quote_ident
from tsharness.connectors.sql import Filters, where_clause
from tsharness.kernel.errors import ConnectorError, MissingExtra


def spark_type(s: pd.Series) -> str:
    if pd.api.types.is_bool_dtype(s):
        return "BOOLEAN"
    if pd.api.types.is_integer_dtype(s):
        return "BIGINT"
    if pd.api.types.is_float_dtype(s):
        return "DOUBLE"
    if pd.api.types.is_datetime64_any_dtype(s):
        return "TIMESTAMP"
    return "STRING"


def _py(v: Any) -> Any:
    if v is None or (isinstance(v, float) and np.isnan(v)) or v is pd.NaT:
        return None
    if isinstance(v, pd.Timestamp):
        return v.to_pydatetime()
    if isinstance(v, (np.integer,)):
        return int(v)
    if isinstance(v, (np.floating,)):
        return float(v)
    if isinstance(v, (np.bool_,)):
        return bool(v)
    if isinstance(v, (datetime, date, str, int, float, bool)):
        return v
    return str(v)


class _CursorMixin:
    """Shared DB-API helpers (cursor → DataFrame)."""

    def _connection(self) -> Any:  # pragma: no cover - overridden
        raise NotImplementedError

    def _fetch_df(self, sql: str, params: Any = None) -> pd.DataFrame:
        cur = self._connection().cursor()
        try:
            cur.execute(sql, params) if params else cur.execute(sql)
            if hasattr(cur, "fetchall_arrow"):
                try:
                    return cur.fetchall_arrow().to_pandas()
                except Exception:  # noqa: BLE001 - fall back to plain rows
                    pass
            if hasattr(cur, "fetch_pandas_all"):
                return cur.fetch_pandas_all()
            rows = cur.fetchall()
            cols = [d[0] for d in (cur.description or [])]
            return pd.DataFrame([tuple(r) for r in rows], columns=cols)
        finally:
            cur.close()

    def _exec(self, sql: str, params: Any = None) -> None:
        cur = self._connection().cursor()
        try:
            cur.execute(sql, params) if params else cur.execute(sql)
        finally:
            cur.close()


# --------------------------------------------------------------------------------------------------------------------
# Databricks
# --------------------------------------------------------------------------------------------------------------------

class DatabricksConnector(_CursorMixin, Connector):
    """Databricks SQL warehouse / Unity Catalog: Delta tables with time travel, history and MERGE."""

    kind = "databricks"
    capabilities = frozenset({"read", "write", "merge", "list", "sql", "time_travel", "history"})
    description = "Databricks SQL warehouse / Unity Catalog (Delta tables, time travel, MERGE)"

    def __init__(self, name: str, server_hostname: str = "", http_path: str = "", access_token: str | None = None,
                 client_id: str | None = None, client_secret: str | None = None, profile: str | None = None,
                 catalog: str | None = None, schema: str | None = None, staging_volume: str | None = None,
                 insert_batch_rows: int = 500, connect_fn: Callable[..., Any] | None = None, **config: Any):
        super().__init__(name, server_hostname=server_hostname, http_path=http_path, catalog=catalog, schema=schema,
                         staging_volume=staging_volume, auth="pat" if access_token else "oauth_m2m" if client_id else
                         "sdk_profile" if profile else "none", **config)
        self.host = server_hostname.replace("https://", "").rstrip("/")
        self.http_path, self.catalog, self.schema = http_path, catalog, schema
        self._token, self._client_id, self._client_secret, self._profile = access_token, client_id, client_secret, profile
        self.staging_volume = staging_volume
        self.batch_rows = insert_batch_rows
        self._connect_fn = connect_fn
        self._con: Any = None

    def _connection(self) -> Any:
        if self._con is not None:
            return self._con
        kw: dict[str, Any] = {"server_hostname": self.host, "http_path": self.http_path}
        if self.catalog:
            kw["catalog"] = self.catalog
        if self.schema:
            kw["schema"] = self.schema
        if self._connect_fn is not None:
            self._con = self._connect_fn(**kw)
            return self._con
        try:
            from databricks import sql as dbsql
        except ImportError as e:
            raise MissingExtra("databricks-sql-connector", "databricks") from e
        if self._token:
            kw["access_token"] = self._token
        elif self._client_id or self._profile:
            try:
                from databricks.sdk.core import Config, oauth_service_principal
            except ImportError as e:
                raise MissingExtra("databricks-sdk", "databricks") from e
            if self._client_id:
                cfg = Config(host=f"https://{self.host}", client_id=self._client_id, client_secret=self._client_secret)
                kw["credentials_provider"] = lambda: oauth_service_principal(cfg)
            else:
                cfg = Config(profile=self._profile)
                kw["credentials_provider"] = lambda: cfg.authenticate
        else:
            raise ConnectorError("Databricks needs access_token (PAT), client_id/client_secret (OAuth M2M) or a CLI profile",
                                 code="NO_CREDENTIALS")
        self._con = dbsql.connect(**kw)
        return self._con

    def close(self) -> None:
        if self._con is not None:
            try:
                self._con.close()
            finally:
                self._con = None

    def workspace_client(self) -> Any:
        """A Databricks SDK WorkspaceClient with this connection's credentials (Jobs, Files, Workspace APIs)."""
        try:
            from databricks.sdk import WorkspaceClient
        except ImportError as e:
            raise MissingExtra("databricks-sdk", "databricks") from e
        host = f"https://{self.host}"
        if self._token:
            return WorkspaceClient(host=host, token=self._token)
        if self._client_id:
            return WorkspaceClient(host=host, client_id=self._client_id, client_secret=self._client_secret)
        if self._profile:
            return WorkspaceClient(profile=self._profile)
        raise ConnectorError("Databricks needs access_token (PAT), client_id/client_secret (OAuth M2M) or a CLI profile",
                             code="NO_CREDENTIALS")

    def fq(self, obj: str) -> str:
        parts = obj.split(".")
        if len(parts) == 1 and self.schema:
            parts = [self.schema, *parts]
        if len(parts) == 2 and self.catalog:
            parts = [self.catalog, *parts]
        return quote_ident(".".join(parts), "`")

    def test(self) -> dict[str, Any]:
        df = self._fetch_df("SELECT current_catalog() AS catalog, current_schema() AS schema, current_version().dbsql_version AS version")
        return {"ok": True, "host": self.host, **(df.iloc[0].to_dict() if len(df) else {})}

    def list_objects(self, prefix: str | None = None, limit: int = 200) -> list[dict[str, Any]]:
        parts = [p for p in (prefix or "").split(".") if p]
        if not parts:
            df = self._fetch_df("SHOW CATALOGS")
            return [{"catalog": r} for r in df.iloc[:, 0].tolist()[:limit]]
        if len(parts) == 1:
            df = self._fetch_df(f"SHOW SCHEMAS IN {quote_ident(parts[0], '`')}")
            return [{"schema": f"{parts[0]}.{r}"} for r in df.iloc[:, 0].tolist()[:limit]]
        df = self._fetch_df(f"SHOW TABLES IN {quote_ident('.'.join(parts[:2]), '`')}")
        name_col = "tableName" if "tableName" in df.columns else df.columns[min(1, len(df.columns) - 1)]
        return [{"table": f"{parts[0]}.{parts[1]}.{t}"} for t in df[name_col].tolist()[:limit]]

    def describe(self, obj: str) -> dict[str, Any]:
        cols = self._fetch_df(f"DESCRIBE TABLE {self.fq(obj)}")
        cols = cols[~cols.iloc[:, 0].astype(str).str.startswith("#") & (cols.iloc[:, 0].astype(str) != "")]
        out: dict[str, Any] = {"table": obj, "columns": dict(zip(cols.iloc[:, 0].astype(str), cols.iloc[:, 1].astype(str)))}
        try:
            det = self._fetch_df(f"DESCRIBE DETAIL {self.fq(obj)}")
            if len(det):
                d = det.iloc[0].to_dict()
                out.update({k: _py(d.get(k)) for k in ("format", "location", "numFiles", "sizeInBytes", "partitionColumns",
                                                        "lastModified") if k in d})
        except Exception as e:  # noqa: BLE001 - views have no detail
            out["detail_error"] = str(e)[:200]
        return out

    def read(self, obj_or_query: str | None, limit: int | None = None, *, columns: list[str] | None = None,
             filters: Filters = None, version: int | None = None, timestamp: str | None = None, **opts: Any) -> pd.DataFrame:
        if obj_or_query and looks_like_sql(obj_or_query):
            return self._fetch_df(ensure_read_only(obj_or_query, "databricks", limit))
        if not obj_or_query:
            raise ConnectorError("give a table (catalog.schema.table) or a SELECT", code="NO_OBJECT")
        cols = ", ".join(quote_ident(c, "`") for c in columns) if columns else "*"
        tt = ""
        if version is not None:
            tt = f" VERSION AS OF {int(version)}"
        elif timestamp:
            tt = f" TIMESTAMP AS OF '{pd.Timestamp(timestamp).isoformat()}'"
        w, params = where_clause(filters, "`", "named")
        lim = f" LIMIT {int(limit)}" if limit else ""
        return self._fetch_df(f"SELECT {cols} FROM {self.fq(obj_or_query)}{tt}{w}{lim}", params or None)

    def history(self, obj: str, limit: int = 20) -> list[dict[str, Any]]:
        df = self._fetch_df(f"DESCRIBE HISTORY {self.fq(obj)} LIMIT {int(limit)}")
        keep = [c for c in ("version", "timestamp", "operation", "operationParameters", "operationMetrics", "userName") if c in df.columns]
        return [{k: _py(v) for k, v in r.items()} for r in df[keep].to_dict("records")]

    # ---- writes ----------------------------------------------------------------------------------------------------
    def _ensure_table(self, df: pd.DataFrame, target: str, partition_by: list[str] | None) -> None:
        cols = ", ".join(f"{quote_ident(c, '`')} {spark_type(df[c])}" for c in df.columns)
        part = f" PARTITIONED BY ({', '.join(quote_ident(c, '`') for c in partition_by)})" if partition_by else ""
        self._exec(f"CREATE TABLE IF NOT EXISTS {self.fq(target)} ({cols}) USING DELTA{part}")

    def _stage(self, df: pd.DataFrame, target: str) -> str:
        """Load df into a staging Delta table (UC Volume + read_files when configured, else batched INSERT)."""
        parts = target.split(".")
        stage = ".".join([*parts[:-1], f"_tsh_stage_{uuid.uuid4().hex[:8]}"])
        if self.staging_volume:
            try:
                from databricks.sdk import WorkspaceClient
            except ImportError as e:
                raise MissingExtra("databricks-sdk", "databricks") from e
            buf = io.BytesIO()
            df.to_parquet(buf, index=False)
            buf.seek(0)
            path = f"{self.staging_volume.rstrip('/')}/{stage.split('.')[-1]}.parquet"
            w = WorkspaceClient(host=f"https://{self.host}", token=self._token) if self._token else WorkspaceClient(profile=self._profile)
            w.files.upload(path, buf, overwrite=True)
            self._exec(f"CREATE TABLE {self.fq(stage)} AS SELECT * FROM read_files('{path}', format => 'parquet')")
            return stage
        self._ensure_table(df, stage, None)
        cols = ", ".join(quote_ident(c, "`") for c in df.columns)
        rows = [tuple(_py(v) for v in r) for r in df.itertuples(index=False, name=None)]
        for start in range(0, len(rows), self.batch_rows):
            chunk = rows[start:start + self.batch_rows]
            params: dict[str, Any] = {}
            values = []
            for i, r in enumerate(chunk):
                marks = []
                for j, v in enumerate(r):
                    k = f"r{i}c{j}"
                    params[k] = v
                    marks.append(f":{k}")
                values.append(f"({', '.join(marks)})")
            self._exec(f"INSERT INTO {self.fq(stage)} ({cols}) VALUES {', '.join(values)}", params)
        return stage

    def write(self, df: pd.DataFrame, target: str, mode: str = "append", *, keys: list[str] | None = None,
              partition_by: list[str] | None = None, predicate: str | None = None, **opts: Any) -> dict[str, Any]:
        if mode not in ("append", "overwrite", "merge", "replace_where"):
            raise ConnectorError(f"unknown write mode {mode}", code="BAD_MODE")
        if mode == "merge" and not keys:
            raise ConnectorError("merge needs keys", code="MERGE_NO_KEYS")
        if mode == "replace_where" and not predicate:
            raise ConnectorError("replace_where needs a predicate", code="NO_PREDICATE")
        self._ensure_table(df, target, partition_by)
        stage = self._stage(df, target)
        t, s = self.fq(target), self.fq(stage)
        cols = ", ".join(quote_ident(c, "`") for c in df.columns)
        try:
            if mode == "append":
                self._exec(f"INSERT INTO {t} ({cols}) SELECT {cols} FROM {s}")
            elif mode == "overwrite":
                self._exec(f"INSERT OVERWRITE {t} ({cols}) SELECT {cols} FROM {s}")
            elif mode == "replace_where":
                self._exec(f"INSERT INTO {t} REPLACE WHERE {predicate} SELECT {cols} FROM {s}")
            else:
                cond = " AND ".join(f"t.{quote_ident(k, '`')} = s.{quote_ident(k, '`')}" for k in keys or [])
                self._exec(f"MERGE WITH SCHEMA EVOLUTION INTO {t} t USING {s} s ON {cond} "
                           "WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *")
        finally:
            self._exec(f"DROP TABLE IF EXISTS {s}")
        return {"target": target, "mode": mode, "rows": len(df), "staging": "volume" if self.staging_volume else "insert"}


# --------------------------------------------------------------------------------------------------------------------
# Snowflake
# --------------------------------------------------------------------------------------------------------------------

class SnowflakeConnector(_CursorMixin, Connector):
    """Snowflake (password, key-pair or SSO auth): read, write_pandas, MERGE, time travel."""

    kind = "snowflake"
    capabilities = frozenset({"read", "write", "merge", "list", "sql", "time_travel"})
    description = "Snowflake warehouse (write_pandas, MERGE, AT(TIMESTAMP) time travel)"

    def __init__(self, name: str, account: str = "", user: str = "", password: str | None = None,
                 authenticator: str | None = None, private_key_file: str | None = None, warehouse: str | None = None,
                 database: str | None = None, schema: str | None = None, role: str | None = None, **config: Any):
        super().__init__(name, account=account, user=user, warehouse=warehouse, database=database, schema=schema, role=role)
        self._kw = {k: v for k, v in dict(account=account, user=user, password=password, authenticator=authenticator,
                                          private_key_file=private_key_file, warehouse=warehouse, database=database,
                                          schema=schema, role=role).items() if v}
        self._con: Any = None

    def _connection(self) -> Any:
        if self._con is None:
            try:
                import snowflake.connector
            except ImportError as e:
                raise MissingExtra("snowflake-connector-python", "snowflake") from e
            self._con = snowflake.connector.connect(**self._kw)
        return self._con

    def close(self) -> None:
        if self._con is not None:
            self._con.close()
            self._con = None

    def test(self) -> dict[str, Any]:
        df = self._fetch_df("SELECT CURRENT_ACCOUNT() AS account, CURRENT_WAREHOUSE() AS warehouse, CURRENT_VERSION() AS version")
        return {"ok": True, **(df.iloc[0].to_dict() if len(df) else {})}

    def list_objects(self, prefix: str | None = None, limit: int = 200) -> list[dict[str, Any]]:
        df = self._fetch_df(f"SHOW TABLES IN SCHEMA {quote_ident(prefix)}" if prefix else "SHOW TABLES")
        name = "name" if "name" in df.columns else df.columns[1]
        return [{"table": t} for t in df[name].tolist()[:limit]]

    def describe(self, obj: str) -> dict[str, Any]:
        df = self._fetch_df(f"DESCRIBE TABLE {quote_ident(obj)}")
        return {"table": obj, "columns": dict(zip(df.iloc[:, 0].astype(str), df.iloc[:, 1].astype(str)))}

    def read(self, obj_or_query: str | None, limit: int | None = None, *, columns: list[str] | None = None,
             filters: Filters = None, timestamp: str | None = None, **opts: Any) -> pd.DataFrame:
        if obj_or_query and looks_like_sql(obj_or_query):
            return self._fetch_df(ensure_read_only(obj_or_query, "snowflake", limit))
        if not obj_or_query:
            raise ConnectorError("give a table or a SELECT", code="NO_OBJECT")
        cols = ", ".join(quote_ident(c) for c in columns) if columns else "*"
        tt = f" AT(TIMESTAMP => '{pd.Timestamp(timestamp).isoformat()}'::TIMESTAMP_LTZ)" if timestamp else ""
        w, params = where_clause(filters, '"', "pyformat")
        lim = f" LIMIT {int(limit)}" if limit else ""
        return self._fetch_df(f"SELECT {cols} FROM {quote_ident(obj_or_query)}{tt}{w}{lim}", params or None)

    def write(self, df: pd.DataFrame, target: str, mode: str = "append", *, keys: list[str] | None = None,
              partition_by: list[str] | None = None, **opts: Any) -> dict[str, Any]:
        from snowflake.connector.pandas_tools import write_pandas

        con = self._connection()
        if mode in ("append", "overwrite"):
            ok, _, n, _ = write_pandas(con, df, target, auto_create_table=True, overwrite=mode == "overwrite", quote_identifiers=True)
            return {"target": target, "mode": mode, "rows": int(n), "ok": bool(ok)}
        if mode != "merge" or not keys:
            raise ConnectorError("merge needs keys", code="MERGE_NO_KEYS")
        stage = f"_TSH_STAGE_{uuid.uuid4().hex[:8].upper()}"
        write_pandas(con, df, stage, auto_create_table=True, table_type="temporary", quote_identifiers=True)
        cond = " AND ".join(f't.{quote_ident(k)} = s.{quote_ident(k)}' for k in keys)
        sets = ", ".join(f"{quote_ident(c)} = s.{quote_ident(c)}" for c in df.columns if c not in keys)
        cols = ", ".join(quote_ident(c) for c in df.columns)
        vals = ", ".join(f"s.{quote_ident(c)}" for c in df.columns)
        self._exec(f"MERGE INTO {quote_ident(target)} t USING {quote_ident(stage)} s ON {cond} "
                   f"WHEN MATCHED THEN UPDATE SET {sets} WHEN NOT MATCHED THEN INSERT ({cols}) VALUES ({vals})")
        return {"target": target, "mode": "merge", "rows": len(df)}


# --------------------------------------------------------------------------------------------------------------------
# BigQuery
# --------------------------------------------------------------------------------------------------------------------

class BigQueryConnector(Connector):
    """Google BigQuery (ADC / service account): query, load_table_from_dataframe, MERGE."""

    kind = "bigquery"
    capabilities = frozenset({"read", "write", "merge", "list", "sql", "time_travel"})
    description = "Google BigQuery (application-default credentials)"

    def __init__(self, name: str, project: str | None = None, dataset: str | None = None, location: str | None = None, **config: Any):
        super().__init__(name, project=project, dataset=dataset, location=location)
        self.project, self.dataset, self.location = project, dataset, location
        self._client: Any = None

    def _c(self) -> Any:
        if self._client is None:
            try:
                from google.cloud import bigquery
            except ImportError as e:
                raise MissingExtra("google-cloud-bigquery", "gcp") from e
            self._client = bigquery.Client(project=self.project, location=self.location)
        return self._client

    def _fq(self, obj: str) -> str:
        parts = obj.split(".")
        if len(parts) == 1 and self.dataset:
            parts = [self.dataset, *parts]
        if len(parts) == 2 and self.project:
            parts = [self.project, *parts]
        return ".".join(parts)

    def test(self) -> dict[str, Any]:
        return {"ok": True, "project": self._c().project}

    def list_objects(self, prefix: str | None = None, limit: int = 200) -> list[dict[str, Any]]:
        c = self._c()
        if not (prefix or self.dataset):
            return [{"dataset": d.dataset_id} for d in list(c.list_datasets(max_results=limit))]
        return [{"table": f"{t.dataset_id}.{t.table_id}"} for t in c.list_tables(prefix or self.dataset, max_results=limit)]

    def describe(self, obj: str) -> dict[str, Any]:
        t = self._c().get_table(self._fq(obj))
        return {"table": obj, "rows": t.num_rows, "columns": {f.name: f.field_type for f in t.schema},
                "partitioning": str(t.time_partitioning) if t.time_partitioning else None}

    def read(self, obj_or_query: str | None, limit: int | None = None, *, columns: list[str] | None = None,
             filters: Filters = None, timestamp: str | None = None, **opts: Any) -> pd.DataFrame:
        if obj_or_query and looks_like_sql(obj_or_query):
            return self._c().query(ensure_read_only(obj_or_query, "bigquery", limit)).to_dataframe()
        if not obj_or_query:
            raise ConnectorError("give a table or a SELECT", code="NO_OBJECT")
        from google.cloud import bigquery

        cols = ", ".join(f"`{c}`" for c in columns) if columns else "*"
        tt = f" FOR SYSTEM_TIME AS OF TIMESTAMP('{pd.Timestamp(timestamp).isoformat()}')" if timestamp else ""
        conds, qp = [], []
        for i, (col, op, val) in enumerate(filters or []):
            if op.lower() not in ("=", "!=", "<", "<=", ">", ">="):
                raise ConnectorError(f"unsupported filter op {op} for BigQuery", code="BAD_FILTER")
            conds.append(f"`{col}` {op} @p{i}")
            qp.append(bigquery.ScalarQueryParameter(f"p{i}", "STRING" if isinstance(val, str) else "FLOAT64" if isinstance(val, float) else "INT64", val))
        w = (" WHERE " + " AND ".join(conds)) if conds else ""
        lim = f" LIMIT {int(limit)}" if limit else ""
        job = self._c().query(f"SELECT {cols} FROM `{self._fq(obj_or_query)}`{tt}{w}{lim}",
                              job_config=bigquery.QueryJobConfig(query_parameters=qp))
        return job.to_dataframe()

    def write(self, df: pd.DataFrame, target: str, mode: str = "append", *, keys: list[str] | None = None,
              partition_by: list[str] | None = None, **opts: Any) -> dict[str, Any]:
        from google.cloud import bigquery

        c = self._c()
        if mode in ("append", "overwrite"):
            cfg = bigquery.LoadJobConfig(write_disposition="WRITE_TRUNCATE" if mode == "overwrite" else "WRITE_APPEND")
            c.load_table_from_dataframe(df, self._fq(target), job_config=cfg).result()
            return {"target": target, "mode": mode, "rows": len(df)}
        if mode != "merge" or not keys:
            raise ConnectorError("merge needs keys", code="MERGE_NO_KEYS")
        stage = f"{self._fq(target)}__tsh_stage_{uuid.uuid4().hex[:8]}"
        c.load_table_from_dataframe(df, stage).result()
        cond = " AND ".join(f"t.`{k}` = s.`{k}`" for k in keys)
        sets = ", ".join(f"`{x}` = s.`{x}`" for x in df.columns if x not in keys)
        cols = ", ".join(f"`{x}`" for x in df.columns)
        try:
            c.query(f"MERGE `{self._fq(target)}` t USING `{stage}` s ON {cond} WHEN MATCHED THEN UPDATE SET {sets} "
                    f"WHEN NOT MATCHED THEN INSERT ({cols}) VALUES ({cols})").result()
        finally:
            c.delete_table(stage, not_found_ok=True)
        return {"target": target, "mode": "merge", "rows": len(df)}


# --------------------------------------------------------------------------------------------------------------------
# Athena
# --------------------------------------------------------------------------------------------------------------------

class AthenaConnector(_CursorMixin, Connector):
    """AWS Athena over S3 / Glue catalog (read-only; write Parquet/Delta to S3 with a files/delta connection)."""

    kind = "athena"
    capabilities = frozenset({"read", "list", "sql"})
    description = "AWS Athena (Glue catalog over S3) — read-only"

    def __init__(self, name: str, s3_staging_dir: str = "", region_name: str | None = None, work_group: str | None = None,
                 schema_name: str = "default", profile_name: str | None = None, **config: Any):
        super().__init__(name, s3_staging_dir=s3_staging_dir, region_name=region_name, work_group=work_group, schema_name=schema_name)
        self._kw = {k: v for k, v in dict(s3_staging_dir=s3_staging_dir, region_name=region_name, work_group=work_group,
                                          schema_name=schema_name, profile_name=profile_name).items() if v}
        self._con: Any = None

    def _connection(self) -> Any:
        if self._con is None:
            try:
                from pyathena import connect
                from pyathena.arrow.cursor import ArrowCursor
            except ImportError as e:
                raise MissingExtra("pyathena", "aws") from e
            self._con = connect(cursor_class=ArrowCursor, **self._kw)
        return self._con

    def _fetch_df(self, sql: str, params: Any = None) -> pd.DataFrame:
        cur = self._connection().cursor()
        cur.execute(sql, params) if params else cur.execute(sql)
        return cur.as_arrow().to_pandas()

    def test(self) -> dict[str, Any]:
        self._fetch_df("SELECT 1")
        return {"ok": True, "region": self._kw.get("region_name")}

    def list_objects(self, prefix: str | None = None, limit: int = 200) -> list[dict[str, Any]]:
        schema = prefix or self._kw.get("schema_name", "default")
        df = self._fetch_df(f"SELECT table_name FROM information_schema.tables WHERE table_schema = '{schema.replace(chr(39), '')}' LIMIT {int(limit)}")
        return [{"table": f"{schema}.{t}"} for t in df.iloc[:, 0].tolist()]

    def describe(self, obj: str) -> dict[str, Any]:
        schema, _, table = obj.rpartition(".")
        df = self._fetch_df("SELECT column_name, data_type FROM information_schema.columns WHERE table_schema = %(s)s AND table_name = %(t)s",
                            {"s": schema or self._kw.get("schema_name", "default"), "t": table})
        return {"table": obj, "columns": dict(zip(df.iloc[:, 0], df.iloc[:, 1]))}

    def read(self, obj_or_query: str | None, limit: int | None = None, *, columns: list[str] | None = None,
             filters: Filters = None, **opts: Any) -> pd.DataFrame:
        if obj_or_query and looks_like_sql(obj_or_query):
            return self._fetch_df(ensure_read_only(obj_or_query, "athena", limit))
        if not obj_or_query:
            raise ConnectorError("give a table or a SELECT", code="NO_OBJECT")
        cols = ", ".join(quote_ident(c) for c in columns) if columns else "*"
        w, params = where_clause(filters, '"', "pyformat")
        lim = f" LIMIT {int(limit)}" if limit else ""
        return self._fetch_df(f"SELECT {cols} FROM {quote_ident(obj_or_query)}{w}{lim}", params or None)
