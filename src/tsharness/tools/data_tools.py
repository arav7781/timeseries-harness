"""Data tools: load a dataset from a file/URI/connector into a canonical artifact, load reference tables, profile."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pandas as pd
from pydantic import BaseModel, Field

from tsharness.core.tools.definition import Risk, ToolResult, ToolRunContext, tool
from tsharness.data.io import read_any
from tsharness.data.schema import DatasetSpec, guess_spec, summarize, to_canonical
from tsharness.kernel.context import Context
from tsharness.kernel.plugin import Plugin


class SourceArgs(BaseModel):
    source: str = Field(description="File path/URI (csv, parquet file or partitioned-parquet folder, xlsx, json; s3://, gs://, "
                                    "abfs:// ok), a Delta table folder, 'connector:<name>' or 'lake:<layer>/<table>[@version]'")
    object: str | None = Field(default=None, description="For connectors: table / object path")
    query: str | None = Field(default=None, description="For SQL connectors: a read-only SELECT")
    limit: int | None = Field(default=None, description="Optional row limit")
    version: int | None = Field(default=None, description="Delta / Databricks time travel: table version")
    filters: list[tuple[str, str, Any]] | None = Field(default=None, description="Partition/row filters [[col, op, value]]")


class LoadDatasetArgs(SourceArgs):
    id_cols: list[str] | None = Field(default=None, description="Columns identifying a series, top->bottom, e.g. [region, store, sku]")
    time_col: str | None = None
    target_col: str | None = None
    freq: str | None = Field(default=None, description="Pandas frequency alias, e.g. W-SUN, MS, D")
    hierarchy: list[str] | None = Field(default=None, description="Hierarchy levels top->bottom (subset of id_cols)")
    exog: list[str] | None = Field(default=None, description="Covariates known in advance (price, promo)")
    roles: dict[str, str] | None = Field(default=None, description="Column roles: price, promo, on_hand, uom, currency")
    description: str = ""


def resolve_source(ctx: Any, args: SourceArgs) -> tuple[pd.DataFrame, dict[str, Any]]:
    src = args.source
    opts: dict[str, Any] = {k: v for k, v in {"version": args.version, "filters": args.filters}.items() if v is not None}
    if src.startswith("lake:"):
        ref = src.split(":", 1)[1]
        version = args.version
        if "@" in ref:
            ref, v = ref.rsplit("@", 1)
            version = int(v)
        layer, _, table = ref.partition("/")
        lake = ctx.lakehouse
        df = lake.read(layer, table, limit=args.limit, **({"version": version} if version is not None else {}),
                       **({"filters": args.filters} if args.filters else {}))
        info: dict[str, Any] = {"lake": f"{layer}/{table}", "version": version, "backend": lake.conn.kind}
        if layer == "silver":
            spec = lake.silver_spec(table)
            if spec is not None:
                info["spec"] = spec.model_dump()
            df = df.drop(columns=[c for c in ("_silver_batch", "_updated_at") if c in df.columns])
        return df, info
    if src.startswith("connector:"):
        name = src.split(":", 1)[1]
        conn = ctx.connectors.get(name)
        df = conn.read(args.query or args.object, limit=args.limit, **opts)
        return df, {"connector": name, "kind": conn.kind, "object": args.object, "query": args.query, "version": args.version}
    path = src
    if "://" not in src and not Path(src).is_absolute():
        path = str(Path(ctx.state["project_dir"]) / src)
    if "://" in path or Path(path).is_dir() or args.filters:
        from tsharness.connectors.files import DeltaConnector, FileConnector

        is_delta = (Path(path) / "_delta_log").exists() if "://" not in path else args.version is not None
        if is_delta:
            parent, _, leaf = path.rstrip("/").rpartition("/")
            df = DeltaConnector("adhoc", root=parent).read(leaf, limit=args.limit, **opts)
            return df, {"path": src, "format": "delta", "version": args.version}
        if Path(path).is_dir() or args.filters:
            parent, _, leaf = path.rstrip("/").rpartition("/")
            df = FileConnector("adhoc", root=parent).read(leaf, limit=args.limit, filters=args.filters)
            return df, {"path": src, "format": "parquet_dataset"}
    return read_any(path, limit=args.limit), {"path": src}


class DataToolsPlugin(Plugin):
    name = "tools.data"
    inject = ("tools", "artifacts")
    optional = ("connectors",)
    description = "Load datasets/tables from files, cloud storage or connectors; profile datasets."

    def apply(self, ctx: Context, config: Any) -> None:
        store = ctx.artifacts

        @tool("load_dataset", risk=Risk.READ, timeout_s=1800)
        def load_dataset(args: LoadDatasetArgs, run: ToolRunContext) -> ToolResult:
            """Load a time-series dataset (file, cloud URI or connector), map columns to the canonical schema
            (unique_id, ds, y + covariates) and store it as a dataset artifact. Column mapping is guessed and can be
            overridden (id_cols, time_col, target_col, roles...). Returns the dataset handle and a summary."""
            raw, source = resolve_source(ctx, args)
            lake_spec = source.pop("spec", None)
            spec = DatasetSpec(**lake_spec) if lake_spec else guess_spec(raw)
            upd = {k: v for k, v in {
                "id_cols": args.id_cols, "time_col": args.time_col, "target_col": args.target_col, "freq": args.freq,
                "hierarchy": args.hierarchy, "exog": args.exog,
            }.items() if v is not None}
            if args.roles is not None:
                upd["roles"] = args.roles
            spec = spec.model_copy(update=upd)
            if args.id_cols is not None and args.hierarchy is None:
                spec.hierarchy = args.id_cols if len(args.id_cols) > 1 else []
            df, spec = to_canonical(raw, spec)
            meta = store.put_frame(df, "dataset", params={"spec": spec.model_dump(), "source": source},
                                   description=args.description or f"dataset from {args.source}", session_id=run.session_id)
            summ = summarize(df, spec)
            return ToolResult(summary={"handle": meta.id, **summ}, artifacts=[meta.id])

        class LoadTableArgs(SourceArgs):
            description: str = ""

        @tool("load_table", risk=Risk.READ)
        def load_table(args: LoadTableArgs, run: ToolRunContext) -> ToolResult:
            """Load a reference table (item master, store list, lead times, inventory positions, FX rates) as-is."""
            df, source = resolve_source(ctx, args)
            meta = store.put_frame(df, "table", params={"source": source}, description=args.description or f"table from {args.source}",
                                   session_id=run.session_id)
            return ToolResult(summary={"handle": meta.id, "rows": len(df), "columns": list(map(str, df.columns))[:50]},
                              artifacts=[meta.id])

        class ProfileArgs(BaseModel):
            handle: str

        @tool("profile_dataset", risk=Risk.READ, concurrency_safe=True)
        def profile_dataset(args: ProfileArgs, run: ToolRunContext) -> ToolResult:
            """Profile a dataset: size, date range, frequency, history lengths, zeros/missing/negatives, column stats,
            and the column-role mapping in use."""
            df = store.get_frame(args.handle)
            spec_d = store.find_param(args.handle, "spec")
            spec = DatasetSpec(**spec_d) if spec_d else None
            s = summarize(df, spec)
            cols = {}
            for c in df.columns[:40]:
                col = df[c]
                info: dict[str, Any] = {"dtype": str(col.dtype), "nulls": int(col.isna().sum())}
                if pd.api.types.is_numeric_dtype(col):
                    info.update(min=float(col.min()) if col.notna().any() else None, max=float(col.max()) if col.notna().any() else None)
                else:
                    info["unique"] = int(col.nunique())
                cols[str(c)] = info
            top = df.groupby("unique_id")["y"].sum().sort_values(ascending=False).head(5)
            s["top_series_by_volume"] = {k: float(v) for k, v in top.items()}
            s["column_stats"] = cols
            return ToolResult(summary=s)

        class RemapArgs(BaseModel):
            handle: str
            freq: str | None = None
            hierarchy: list[str] | None = None
            exog: list[str] | None = None
            roles: dict[str, str] | None = None

        @tool("update_dataset_spec", risk=Risk.COMPUTE)
        def update_dataset_spec(args: RemapArgs, run: ToolRunContext) -> ToolResult:
            """Change a dataset's declared frequency, hierarchy, covariates or column roles (new version)."""
            df = store.get_frame(args.handle)
            spec = DatasetSpec(**(store.find_param(args.handle, "spec") or {}))
            upd = {k: v for k, v in args.model_dump().items() if k != "handle" and v is not None}
            spec = spec.model_copy(update=upd)
            meta = store.put_frame(df, "dataset", parents=[args.handle], params={"spec": spec.model_dump(), "op": "update_spec"},
                                   description="spec updated", session_id=run.session_id)
            return ToolResult(summary={"handle": meta.id, "spec": spec.model_dump()}, artifacts=[meta.id])

        for t in (load_dataset, load_table, profile_dataset, update_dataset_spec):
            ctx.track(ctx.tools.register(t))
