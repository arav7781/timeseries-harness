"""Data-engineering tools: the agent measures a table's physical health (key skew, partitioning, small files, shuffle
size), writes the Spark job that fixes it, checks any job code, and hands it to the scheduler (``schedule_job`` with the
code handle) to run on Databricks.

- ``diagnose_data_layout``: hot keys / null keys, partition skew and over-partitioning, small files (from the Delta log
  when the table is Delta, or ``DESCRIBE DETAIL`` on Databricks), the shuffle partitions the data needs, broadcast or not.
- ``generate_spark_job``: PySpark for aggregate / join / compact / repartition, with the diagnosis' fixes applied
  (salting, broadcast, AQE, shuffle partitions, repartition before write, OPTIMIZE / ZORDER); checked and stored.
- ``check_job_code``: safety (shell, eval, hard-coded secrets, destructive SQL) and Spark anti-patterns, line by line."""

from __future__ import annotations

from pathlib import Path
from typing import Any, Literal

import pandas as pd
from pydantic import BaseModel, Field, field_validator

from tsharness.core.tools.definition import Risk, ToolResult, ToolRunContext, tool
from tsharness.dataeng.layout import MB, diagnose, file_layout
from tsharness.dataeng.sparkgen import SparkJobSpec, check_code, generate
from tsharness.kernel.context import Context
from tsharness.kernel.plugin import Plugin
from tsharness.tools.data_tools import SourceArgs, resolve_source


def _delta_actions(ctx: Any, source: str, obj: str | None) -> Any | None:
    """Delta add actions (one row per data file) for the source, when it is a Delta table we can open."""
    from deltalake import DeltaTable

    try:
        if source.startswith("lake:"):
            layer, _, table = source.split(":", 1)[1].split("@")[0].partition("/")
            lake = ctx.lakehouse
            if lake.conn.kind != "delta":
                return None
            return lake.conn._dt(lake.table(layer, table)).get_add_actions(flatten=True)
        if source.startswith("connector:"):
            conn = ctx.connectors.get(source.split(":", 1)[1])
            if not obj:
                return None
            if getattr(conn, "kind", None) == "delta":
                return conn._dt(obj).get_add_actions(flatten=True)
            if getattr(conn, "kind", None) == "adls" and conn._kind_of(obj) == "delta":
                return conn.delta._dt(obj).get_add_actions(flatten=True)
            return None
        path = source if "://" in source or Path(source).is_absolute() else str(Path(ctx.state["project_dir"]) / source)
        if "://" not in path and not (Path(path) / "_delta_log").exists():
            return None
        return DeltaTable(path).get_add_actions(flatten=True)
    except Exception:  # noqa: BLE001 - layout is extra evidence; the key analysis still runs without it
        return None


def _databricks_layout(ctx: Any, source: str, obj: str | None) -> dict[str, Any] | None:
    if not (source.startswith("connector:") and obj):
        return None
    conn = ctx.connectors.get(source.split(":", 1)[1])
    if getattr(conn, "kind", None) != "databricks":
        return None
    try:
        d = conn.describe(obj)
    except Exception:  # noqa: BLE001
        return None
    files, size = d.get("numFiles"), d.get("sizeInBytes")
    if not files or not size:
        return None
    avg = size / files / MB
    return {"files": int(files), "bytes": int(size), "avg_file_mb": round(avg, 2), "median_file_mb": round(avg, 2),
            "small_files": int(files) if avg < 32 else 0, "small_file_share": 1.0 if avg < 32 else 0.0,
            "partition_columns": d.get("partitionColumns") or [], "from": "DESCRIBE DETAIL (averages only)"}


class DiagnoseArgs(SourceArgs):
    keys: list[list[str]] = Field(default_factory=list, description="Join / group-by keys to test for skew, each a list of columns, "
                                                                    "e.g. [['store_id'], ['store_id', 'item_id']]. Empty: id-like columns are guessed")
    partition_col: str | None = Field(default=None, description="Column the table is (or would be) partitioned by, e.g. a date or region")
    dim_source: str | None = Field(default=None, description="The other side of a planned join (same forms as source): decides broadcast vs shuffle")
    dim_mb: float | None = Field(default=None, description="Or its size in MB, if known")
    cores: int | None = Field(default=None, description="Total executor cores of the cluster (makes the shuffle-partition advice fit the cluster)")
    sample_rows: int = Field(default=2_000_000, ge=1000, le=50_000_000, description="Rows read to measure key skew")

    @field_validator("keys", mode="before")
    @classmethod
    def _keys(cls, v: Any) -> Any:
        if isinstance(v, str):
            v = [v]
        return [[k] if isinstance(k, str) else k for k in (v or [])]


def _guess_keys(df: pd.DataFrame) -> list[list[str]]:
    out = []
    for c in df.columns:
        lc = str(c).lower()
        if (lc.endswith("_id") or lc in ("sku", "item", "store", "location", "supplier", "customer", "unique_id")) and df[c].nunique() > 1:
            out.append([str(c)])
    return out[:4]


class GenerateArgs(SparkJobSpec):
    diagnosis_handle: str | None = Field(default=None, description="A diagnose_data_layout handle (lay_...): its fixes are applied "
                                                                   "(salt for hot keys, broadcast, shuffle partitions, AQE settings)")
    name: str = Field(default="", description="Short name for the job code")


class CheckArgs(BaseModel):
    code: str | None = Field(default=None, description="The code to check")
    code_handle: str | None = Field(default=None, description="Or a code handle (code_...)")
    language: Literal["python", "pyspark", "sql"] = "pyspark"
    allow_destructive: bool = Field(default=False, description="Allow DROP / TRUNCATE / file deletes (only when the user asked for them)")
    save: bool = Field(default=True, description="Store the code (if it passes) so schedule_job can take its handle")


class DataEngPlugin(Plugin):
    name = "tools.dataeng"
    inject = ("tools", "artifacts")
    optional = ("connectors", "lakehouse")
    description = "Data engineering for Spark / Databricks: diagnose skew, partitions, small files and shuffle; generate and check job code."

    def apply(self, ctx: Context, config: Any) -> None:
        store = ctx.artifacts

        @tool("diagnose_data_layout", risk=Risk.READ, timeout_s=1800, concurrency_safe=True, tags=("dataeng",))
        def diagnose_data_layout(args: DiagnoseArgs, run: ToolRunContext) -> ToolResult:
            """Measure how a table will behave in Spark before a pipeline touches it: hot keys and null keys that pin one
            task in a join / aggregation (rows per key, max vs median, top-1 share, Gini), partition skew and too many
            partitions, small files and file sizes (from the Delta log, or Databricks DESCRIBE DETAIL), how many shuffle
            partitions the data needs (~128 MB each, AQE settings) and whether a join side can be broadcast. Every finding
            has its evidence and a fix; pass the handle to generate_spark_job to get code with the fixes applied."""
            actions = _delta_actions(ctx, args.source, args.object)
            layout = file_layout(actions) if actions is not None else _databricks_layout(ctx, args.source, args.object)
            sargs = args.model_copy(update={"limit": args.limit or args.sample_rows})
            df, src = resolve_source(ctx, sargs)
            total_rows = None
            if actions is not None:
                import pyarrow as pa

                t = pa.table(actions)
                if "num_records" in t.column_names:
                    total_rows = int(pd.Series(t.column("num_records").to_pylist()).fillna(0).sum()) or None
            keys = args.keys or _guess_keys(df)
            missing = sorted({c for k in keys for c in k if c not in df.columns})
            if missing:
                raise ValueError(f"columns not in the table: {missing}; columns are {list(map(str, df.columns))[:40]}")
            pcol = args.partition_col or ((layout or {}).get("partition_columns") or [None])[0]
            dim_bytes = args.dim_mb * MB if args.dim_mb is not None else None
            if args.dim_source and dim_bytes is None:
                dim, _ = resolve_source(ctx, SourceArgs(source=args.dim_source, limit=5_000_000))
                dim_bytes = float(dim.memory_usage(deep=True).sum())
            out = diagnose(df, keys, partition_col=pcol, layout=layout, total_rows=total_rows, dim_bytes=dim_bytes, cores=args.cores)
            out["source"] = {"source": args.source, "object": args.object, **{k: v for k, v in src.items() if k != "spec"}}
            hot = next((f for f in out["findings"] if f["issue"] == "hot_key"), None)
            out["suggested_spec"] = {"shuffle_partitions": out["shuffle"]["shuffle_partitions"], "salt": hot["salt"] if hot else 0,
                                     "broadcast": any(f["issue"] == "broadcast_join" for f in out["findings"]),
                                     "partition_by": [] if any(f["issue"] == "over_partitioned" for f in out["findings"]) else ([pcol] if pcol else []),
                                     "cluster_by": [pcol] if pcol and any(f["issue"] in ("over_partitioned", "small_files") for f in out["findings"]) else []}
            meta = store.put_json(out, "layout", params={"source": args.source, "object": args.object},
                                  description=f"data layout diagnosis of {args.object or args.source}", session_id=run.session_id)
            brief_keys = [{**{k: v for k, v in s.items() if k != "top"}, "top": s["top"][:5]} for s in out["keys"]]
            return ToolResult(summary={"view": "dataeng_diagnosis", "handle": meta.id, "status": out["status"], "rows_measured": out["rows_measured"],
                                       "rows_estimated": out["rows_estimated"], "sampled": out["sampled"], "est_mb": out["est_mb"],
                                       "findings": out["findings"], "keys": brief_keys, "layout": out["layout"], "shuffle": out["shuffle"],
                                       "suggested_spec": out["suggested_spec"]}, artifacts=[meta.id])

        @tool("generate_spark_job", risk=Risk.COMPUTE, concurrency_safe=True, tags=("dataeng",))
        def generate_spark_job(args: GenerateArgs, run: ToolRunContext) -> ToolResult:
            """Write a PySpark job for Databricks: aggregate (group + measures), join (fact + dimension), compact (OPTIMIZE /
            ZORDER + auto-compaction) or repartition (rewrite with a better layout), with the fixes a diagnosis calls for:
            two-phase salted aggregation or salted join for hot keys, broadcast for small dimensions, AQE + shuffle
            partitions sized for the data, repartition by the partition column before writing, MERGE for idempotent upserts.
            The code is checked and stored; show it to the user, then schedule it with schedule_job(code_handle=...)."""
            spec = SparkJobSpec(**args.model_dump(exclude={"diagnosis_handle", "name"}))
            conf: dict[str, str] = {}
            applied: list[str] = []
            if args.diagnosis_handle:
                dg = store.get_json(args.diagnosis_handle)
                conf = dict(dg.get("shuffle", {}).get("conf") or {})
                sug = dg.get("suggested_spec") or {}
                upd: dict[str, Any] = {}
                if spec.shuffle_partitions is None and sug.get("shuffle_partitions"):
                    upd["shuffle_partitions"] = sug["shuffle_partitions"]
                    applied.append(f"shuffle partitions {sug['shuffle_partitions']}")
                if spec.kind in ("aggregate", "join") and spec.salt == 0 and sug.get("salt") and not (spec.kind == "join" and (spec.broadcast or sug.get("broadcast"))):
                    upd["salt"] = sug["salt"]
                    applied.append(f"salt {sug['salt']} for hot keys")
                if spec.kind == "join" and not spec.broadcast and sug.get("broadcast"):
                    upd["broadcast"] = True
                    applied.append("broadcast the small side")
                if not spec.cluster_by and sug.get("cluster_by"):
                    upd["cluster_by"] = sug["cluster_by"]
                    applied.append(f"ZORDER by {', '.join(sug['cluster_by'])}")
                spec = spec.model_copy(update=upd)
            out = generate(spec, conf)
            chk = check_code(out["code"], "pyspark")
            doc = {"code": out["code"], "language": "pyspark", "explain": out["explain"], "spec": spec.model_dump(), "check": chk,
                   "name": args.name or f"{spec.kind} {spec.target or spec.source}"}
            meta = store.put_json(doc, "job_code", parents=[args.diagnosis_handle] if args.diagnosis_handle else [],
                                  params={"kind": spec.kind, "source": spec.source}, description=f"Spark job: {doc['name']}", session_id=run.session_id)
            return ToolResult(summary={"view": "job_code", "handle": meta.id, "name": doc["name"], "language": "pyspark", "code": out["code"],
                                       "explain": out["explain"], "applied_from_diagnosis": applied, "check": chk,
                                       "next": "schedule_job(name=..., code_handle=..., target='databricks', target_options={connection: ...})"},
                              artifacts=[meta.id])

        @tool("check_job_code", risk=Risk.READ, concurrency_safe=True, tags=("dataeng",))
        def check_job_code(args: CheckArgs, run: ToolRunContext) -> ToolResult:
            """Check job code (Python / PySpark / SQL) before it is scheduled: errors block it (shell / subprocess / eval,
            hard-coded secrets or tokens, DROP / TRUNCATE / DELETE without WHERE, file deletes); warnings name Spark
            anti-patterns with a fix (collect / toPandas on big data, coalesce(1), Python UDFs, cross joins, groupByKey,
            count in loops, cache without unpersist, AQE off). Use it on code you write before schedule_job."""
            if args.code_handle:
                doc = store.get_json(args.code_handle)
                code, lang = doc["code"], doc.get("language", args.language)
            elif args.code:
                code, lang = args.code, args.language
            else:
                raise ValueError("give code or code_handle")
            chk = check_code(code, lang, allow_destructive=args.allow_destructive)
            out: dict[str, Any] = {"view": "code_check", "language": lang, "lines": len(code.splitlines()), **chk}
            if args.save and chk["ok"] and not args.code_handle:
                meta = store.put_json({"code": code, "language": lang, "check": chk, "name": "agent-written job"}, "job_code",
                                      params={"kind": "custom"}, description="job code (checked)", session_id=run.session_id)
                out["handle"] = meta.id
                return ToolResult(summary=out, artifacts=[meta.id])
            return ToolResult(summary=out)

        for t in (diagnose_data_layout, generate_spark_job, check_job_code):
            ctx.track(ctx.tools.register(t))
