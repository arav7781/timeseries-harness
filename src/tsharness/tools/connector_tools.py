"""Connectors plugin: provides ``ctx.connectors`` (registry of connector kinds + configured connections) and tools to
list / test / browse / query sources and write results back (write-back requires approval)."""

from __future__ import annotations

from pathlib import Path
from typing import Any, Literal

from pydantic import BaseModel, Field

from tsharness.connectors.adls import ADLSConnector
from tsharness.connectors.base import ConnectorService
from tsharness.connectors.cloud import (
    AthenaConnector,
    BigQueryConnector,
    DatabricksConnector,
    SnowflakeConnector,
)
from tsharness.connectors.files import DeltaConnector, FileConnector
from tsharness.connectors.sql import DuckDBConnector, SQLAlchemyConnector
from tsharness.core.tools.definition import Risk, ToolResult, ToolRunContext, tool
from tsharness.kernel.context import Context
from tsharness.kernel.effects import Disposer
from tsharness.kernel.plugin import Plugin
from tsharness.tools._common import records

BUILTIN_KINDS = {
    "files": FileConnector, "parquet": FileConnector, "s3": FileConnector, "gcs": FileConnector, "adls": ADLSConnector,
    "delta": DeltaConnector, "duckdb": DuckDBConnector, "sql": SQLAlchemyConnector, "postgres": SQLAlchemyConnector,
    "mysql": SQLAlchemyConnector, "mssql": SQLAlchemyConnector, "synapse": SQLAlchemyConnector,
    "redshift": SQLAlchemyConnector, "sqlite": SQLAlchemyConnector, "databricks": DatabricksConnector,
    "snowflake": SnowflakeConnector, "bigquery": BigQueryConnector, "athena": AthenaConnector,
}


class ConnectorsPlugin(Plugin):
    name = "connectors"
    inject = ("tools", "artifacts")
    provides = ("connectors",)
    description = "Data connectors: files/Parquet, Delta Lake, ADLS Gen2, S3, GCS, DuckDB, SQL databases, Databricks, Snowflake, BigQuery, Athena."

    class Config(BaseModel):
        connections: dict[str, dict[str, Any]] = Field(default_factory=dict,
                                                       description="name -> {kind: delta|files|databricks|..., ...settings}")

    def apply(self, ctx: Context, config: Config) -> None:
        svc = ConnectorService()
        for kind, cls in BUILTIN_KINDS.items():
            ctx.track(svc.register_kind(kind, cls))
        project = ctx.state.get("project_dir")
        for name, cfg in config.connections.items():
            cfg = dict(cfg)
            kind = cfg.pop("kind", None)
            if not kind:
                continue
            if project and kind in ("files", "parquet", "delta") and "root" in cfg and "://" not in str(cfg["root"]) \
                    and not str(cfg["root"]).startswith(("/", "${")):
                cfg["root"] = str((Path(project) / cfg["root"]).resolve())
            ctx.track(svc.configure(name, kind, **cfg))
        ctx.provide("connectors", svc)
        ctx.track(Disposer(svc.close_all, label="connectors.close_all"))
        store = ctx.artifacts

        @tool("list_connections", risk=Risk.READ, concurrency_safe=True)
        def list_connections(args: BaseModel, run: ToolRunContext) -> ToolResult:
            """List configured data connections and all available connector kinds (with what each can do)."""
            return ToolResult(summary={"connections": svc.list(), "kinds": svc.kinds()})

        class NameArgs(BaseModel):
            connection: str

        @tool("test_connection", risk=Risk.READ)
        def test_connection(args: NameArgs, run: ToolRunContext) -> ToolResult:
            """Check that a connection works (credentials, network, permissions)."""
            c = svc.get(args.connection)
            return ToolResult(summary={"connection": args.connection, "kind": c.kind, **c.test()})

        class BrowseArgs(BaseModel):
            connection: str
            prefix: str | None = Field(default=None, description="Folder / schema / catalog.schema to list")
            limit: int = Field(default=100, ge=1, le=1000)

        @tool("browse_connection", risk=Risk.READ, concurrency_safe=True)
        def browse_connection(args: BrowseArgs, run: ToolRunContext) -> ToolResult:
            """List objects in a connection: files/datasets, Delta tables, schemas or tables."""
            return ToolResult(summary={"connection": args.connection, "objects": svc.get(args.connection).list_objects(args.prefix, args.limit)})

        class DescribeArgs(BaseModel):
            connection: str
            object: str

        @tool("describe_object", risk=Risk.READ, concurrency_safe=True)
        def describe_object(args: DescribeArgs, run: ToolRunContext) -> ToolResult:
            """Describe a table/file/dataset: columns and types, rows, partitions, Delta version and last operation."""
            return ToolResult(summary=svc.get(args.connection).describe(args.object))

        class HistoryArgs(BaseModel):
            connection: str
            object: str
            limit: int = Field(default=20, ge=1, le=200)

        @tool("table_history", risk=Risk.READ, concurrency_safe=True)
        def table_history(args: HistoryArgs, run: ToolRunContext) -> ToolResult:
            """Delta / Databricks table history: every version with its operation (WRITE, MERGE, ...) and metrics."""
            return ToolResult(summary={"object": args.object, "history": svc.get(args.connection).history(args.object, args.limit)})

        class QueryArgs(BaseModel):
            connection: str
            query: str = Field(description="Table/file path or a read-only SELECT")
            limit: int = Field(default=100_000, ge=1, le=5_000_000)
            version: int | None = Field(default=None, description="Delta/Databricks time travel: table version")
            timestamp: str | None = Field(default=None, description="Time travel: as of this timestamp")
            filters: list[tuple[str, str, Any]] | None = Field(default=None, description="[[column, op, value]] e.g. [[\"state\",\"=\",\"CA\"]]")
            columns: list[str] | None = None

        @tool("query_connection", risk=Risk.READ, timeout_s=900)
        def query_connection(args: QueryArgs, run: ToolRunContext) -> ToolResult:
            """Read data from a connection (read-only SQL is validated; row-limited; Delta/Databricks time travel) into
            a table artifact. Use load_dataset with source='connector:<name>' to load a forecastable dataset instead."""
            kw: dict[str, Any] = {"columns": args.columns, "filters": args.filters}
            if args.version is not None:
                kw["version"] = args.version
            if args.timestamp:
                kw["timestamp"] = args.timestamp
            df = svc.get(args.connection).read(args.query, limit=args.limit, **{k: v for k, v in kw.items() if v is not None})
            meta = store.put_frame(df, "table", params={"connection": args.connection, "query": args.query, "version": args.version},
                                   description=f"query on {args.connection}", session_id=run.session_id)
            return ToolResult(summary={"handle": meta.id, "rows": len(df), "columns": list(map(str, df.columns))[:60],
                                       "preview": records(df, 5)}, artifacts=[meta.id])

        class WriteArgs(BaseModel):
            handle: str = Field(description="Artifact to write (forecast, policy, table ...)")
            connection: str
            target: str = Field(description="Table name / path, e.g. main.planning.forecast or gold/forecast")
            mode: Literal["append", "overwrite", "merge", "replace_where"] = "append"
            keys: list[str] | None = Field(default=None, description="Merge keys (mode=merge)")
            predicate: str | None = Field(default=None, description="For replace_where, e.g. run_id = 'run_1'")
            partition_by: list[str] | None = None

        @tool("write_back", risk=Risk.WRITE, timeout_s=1800, tags=("external_write",))
        def write_back(args: WriteArgs, run: ToolRunContext) -> ToolResult:
            """Write an artifact to an external system (warehouse table, Delta table, Parquet dataset). Requires approval."""
            df = store.get_frame(args.handle)
            res = svc.get(args.connection).write(df, args.target, mode=args.mode, keys=args.keys, partition_by=args.partition_by,
                                                 **({"predicate": args.predicate} if args.predicate else {}))
            return ToolResult(summary={"connection": args.connection, **res})

        for t in (list_connections, test_connection, browse_connection, describe_object, table_history, query_connection, write_back):
            ctx.track(ctx.tools.register(t))
