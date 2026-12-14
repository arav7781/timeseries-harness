"""Lakehouse plugin: medallion (bronze → silver → gold) on Delta Lake (local or cloud), Parquet or Databricks.

Provides ``ctx.lakehouse`` and tools: lake_overview, lake_ingest_bronze, lake_build_silver, lake_publish_gold,
lake_read, lake_history, lake_diff. ``load_dataset(source="lake:silver/<table>")`` loads a silver table (optionally
``@<version>`` for time travel) straight into the forecasting pipeline.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any, Literal

import pandas as pd
from pydantic import BaseModel, Field

from tsharness.connectors.files import DeltaConnector, FileConnector
from tsharness.core.tools.definition import Risk, ToolResult, ToolRunContext, tool
from tsharness.data.schema import DatasetSpec
from tsharness.kernel.context import Context
from tsharness.kernel.plugin import Plugin
from tsharness.lakehouse.medallion import LAYER_DESCRIPTIONS, STRUCTURAL_FIXES, Lakehouse, new_run_id
from tsharness.quality.base import CheckContext, DQThresholds
from tsharness.quality.fixes import apply_fix, plan_autofix
from tsharness.tools._common import records
from tsharness.tools.data_tools import SourceArgs, resolve_source


def gold_frames(store: Any, *, forecast_handle: str | None, policy_handle: str | None, leaderboard_handle: str | None,
                issues_handle: str | None, exceptions: Any | None) -> dict[str, pd.DataFrame]:
    """Turn harness artifacts into gold tables."""
    out: dict[str, pd.DataFrame] = {}
    if forecast_handle:
        fc = store.get_frame(forecast_handle)
        meta = store.meta(forecast_handle)
        if "node" in fc.columns:
            g = fc.rename(columns={"node": "series", "reconciled": "forecast", "base": "base_forecast"})
            g["method"] = meta.params.get("method")
        else:
            g = fc[fc["model"] == "Ensemble"].rename(columns={"unique_id": "series", "yhat": "forecast"}) if "model" in fc.columns else fc
            g = g.assign(level="bottom", is_bottom=True, base_forecast=g["forecast"], method="ensemble")
        keep = ["series", "level", "is_bottom", "ds", "base_forecast", "forecast", *[c for c in g.columns if c.startswith("q") and c[1:].isdigit()], "method"]
        out["demand_forecast"] = g[[c for c in keep if c in g.columns]].assign(forecast_handle=forecast_handle)
    if policy_handle:
        out["inventory_policy"] = store.get_frame(policy_handle).assign(policy_handle=policy_handle)
    if leaderboard_handle:
        lb = store.get_json(leaderboard_handle)
        out["forecast_accuracy"] = pd.DataFrame(lb.get("leaderboard_holdout", [])).assign(baseline=lb.get("baseline"),
                                                                                           leaderboard_handle=leaderboard_handle)
    if issues_handle:
        rep = store.get_json(issues_handle)
        rows = [{"code": i["code"], "family": i["family"], "severity": i["severity"], "message": i["message"],
                 "n_rows": i.get("n_rows"), "n_series": i.get("n_series"), "fix": (i.get("fix") or {}).get("action")}
                for i in rep.get("issues", [])]
        card = rep.get("scorecard", {})
        out["dq_scorecard"] = pd.DataFrame(rows or [{"code": "none", "family": "", "severity": "info", "message": "no issues",
                                                     "n_rows": 0, "n_series": 0, "fix": None}]).assign(
            score=card.get("score"), status=card.get("status"), issues_handle=issues_handle)
    if exceptions is not None:
        items = exceptions.list("active", limit=100000)
        out["exceptions"] = pd.DataFrame([i.model_dump(include={"id", "kind", "severity", "status", "unique_id", "title",
                                                                "suggested_action", "owner", "occurrences"}) for i in items]
                                         or [{"id": None, "kind": None, "severity": None, "status": None, "unique_id": None,
                                              "title": None, "suggested_action": None, "owner": None, "occurrences": 0}])
    return out


class LakehousePlugin(Plugin):
    name = "lakehouse"
    inject = ("tools", "artifacts")
    optional = ("connectors", "dq", "exceptions")
    provides = ("lakehouse",)
    description = "Medallion lakehouse (bronze/silver/gold) on Delta Lake, Parquet or Databricks."

    class Config(BaseModel):
        connection: str | None = Field(default=None, description="Connection name in `connectors` (delta / files / databricks). "
                                                                 "Default: a local Delta lake at <project>/<root>")
        root: str = "lakehouse"
        format: Literal["delta", "parquet"] = "delta"
        layout: dict[str, str] = Field(default_factory=dict, description="layer -> folder/schema override")
        gold_requires_approval: bool = True

    def apply(self, ctx: Context, config: Config) -> None:
        store = ctx.artifacts
        if config.connection:
            conn = ctx.connectors.get(config.connection)
            local = conn.kind in ("delta", "files") and "://" not in str(getattr(conn, "root", "://"))
        else:
            root = Path(config.root)
            if not root.is_absolute():
                root = Path(ctx.state.get("project_dir", ".")) / root
            root.mkdir(parents=True, exist_ok=True)
            conn = (DeltaConnector if config.format == "delta" else FileConnector)("lakehouse", root=str(root))
            local = True
            if ctx.has("connectors"):
                ctx.track(ctx.connectors.add(conn))
        lake = Lakehouse(conn, config.layout or None)
        ctx.provide("lakehouse", lake)
        stage_risk = Risk.COMPUTE if local else Risk.WRITE
        gold_risk = Risk.WRITE if (config.gold_requires_approval or not local) else Risk.COMPUTE

        @tool("lake_overview", risk=Risk.READ, concurrency_safe=True)
        def lake_overview(args: BaseModel, run: ToolRunContext) -> ToolResult:
            """Show the medallion lakehouse: bronze / silver / gold tables with versions, rows and last operation,
            plus what each layer means."""
            ov = lake.overview()
            ov["recent_runs"] = records(lake.audit_log(limit=10)[["ts", "layer", "table", "operation", "run_id", "rows_written"]], 10)
            return ToolResult(summary=ov)

        class IngestArgs(SourceArgs):
            table: str = Field(description="Bronze table name, e.g. sales")
            batch_id: str | None = Field(default=None, description="Optional batch id (default: content hash → idempotent)")

        @tool("lake_ingest_bronze", risk=stage_risk, timeout_s=1800)
        def lake_ingest_bronze(args: IngestArgs, run: ToolRunContext) -> ToolResult:
            """Land raw data (file, cloud URI, Parquet dataset, Delta table or connector) in a BRONZE table exactly as
            received, with ingestion metadata. Re-ingesting the same content is a no-op."""
            raw, source = resolve_source(ctx, args)
            res = lake.ingest_bronze(raw, args.table, source, args.batch_id)
            return ToolResult(summary={**res, "layer": "bronze", "meaning": LAYER_DESCRIPTIONS["bronze"]})

        class SilverArgs(BaseModel):
            bronze_table: str
            silver_table: str | None = Field(default=None, description="Default: same name as bronze")
            id_cols: list[str] = Field(description="Series key columns top→bottom, e.g. [state, store, item]")
            time_col: str
            target_col: str
            freq: str | None = None
            hierarchy: list[str] | None = None
            exog: list[str] | None = None
            roles: dict[str, str] | None = None
            master_handle: str | None = Field(default=None, description="Item master table (for UoM pack sizes, supersession)")
            full_refresh: bool = Field(default=False, description="Rebuild silver from all bronze batches")

        @tool("lake_build_silver", risk=stage_risk, timeout_s=3600)
        def lake_build_silver(args: SilverArgs, run: ToolRunContext) -> ToolResult:
            """Promote new BRONZE batches to SILVER: parse and validate (bad rows → quarantine with a reason), resolve
            duplicates and restatements latest-wins, apply structural data fixes (duplicates, misaligned periods, unit
            of measure, currency, supersession), and MERGE into the versioned silver table."""
            spec = DatasetSpec(id_cols=args.id_cols, time_col=args.time_col, target_col=args.target_col, freq=args.freq,
                               hierarchy=args.hierarchy if args.hierarchy is not None else (args.id_cols if len(args.id_cols) > 1 else []),
                               exog=args.exog or [], roles=args.roles or {})
            checks = ctx.dq if ctx.has("dq") else None
            if checks is None:
                from tsharness.quality.base import DEFAULT_CHECKS, CheckRegistry

                checks = CheckRegistry()
                for c in DEFAULT_CHECKS:
                    checks.add(c)
            master = store.get_frame(args.master_handle) if args.master_handle else None
            res = lake.build_silver(args.bronze_table, args.silver_table or args.bronze_table, spec, checks=checks,
                                    check_ctx=lambda s, m: CheckContext(spec=s, thresholds=DQThresholds(), master=m),
                                    apply_fix=apply_fix, plan_autofix=plan_autofix, master=master, full_refresh=args.full_refresh)
            res.pop("spec", None)
            return ToolResult(summary={**res, "layer": "silver", "structural_fix_set": list(STRUCTURAL_FIXES),
                                       "meaning": LAYER_DESCRIPTIONS["silver"],
                                       "next": f"load_dataset(source='lake:silver/{args.silver_table or args.bronze_table}') then forecast"})

        class GoldArgs(BaseModel):
            run_id: str | None = Field(default=None, description="Planning run id (default: new id). Re-publishing a run replaces it")
            forecast_handle: str | None = Field(default=None, description="Forecast (reconciled preferred)")
            policy_handle: str | None = None
            leaderboard_handle: str | None = None
            issues_handle: str | None = None
            include_exceptions: bool = True

        @tool("lake_publish_gold", risk=gold_risk, timeout_s=1800, tags=("publish",))
        def lake_publish_gold(args: GoldArgs, run: ToolRunContext) -> ToolResult:
            """Publish a planning run to GOLD tables (demand_forecast at every hierarchy level, inventory_policy,
            forecast_accuracy, dq_scorecard, exceptions), stamped with run_id so past runs remain comparable."""
            run_id = args.run_id or new_run_id()
            frames = gold_frames(store, forecast_handle=args.forecast_handle, policy_handle=args.policy_handle,
                                 leaderboard_handle=args.leaderboard_handle, issues_handle=args.issues_handle,
                                 exceptions=ctx.exceptions if (args.include_exceptions and ctx.has("exceptions")) else None)
            lineage = [h for h in (args.forecast_handle, args.policy_handle, args.leaderboard_handle, args.issues_handle) if h]
            published = [lake.publish_gold(df, name, run_id, lineage=lineage) for name, df in frames.items()]
            return ToolResult(summary={"run_id": run_id, "tables": published, "layer": "gold", "meaning": LAYER_DESCRIPTIONS["gold"]})

        class ReadArgs(BaseModel):
            layer: Literal["bronze", "silver", "gold"]
            table: str
            version: int | None = Field(default=None, description="Time travel: read this table version")
            filters: list[tuple[str, str, Any]] | None = None
            columns: list[str] | None = None
            limit: int = Field(default=200_000, ge=1, le=5_000_000)

        @tool("lake_read", risk=Risk.READ, timeout_s=600)
        def lake_read(args: ReadArgs, run: ToolRunContext) -> ToolResult:
            """Read a lakehouse table (any layer; optional time travel to a past version) into a table artifact."""
            kw: dict[str, Any] = {k: v for k, v in {"version": args.version, "filters": args.filters, "columns": args.columns}.items() if v is not None}
            df = lake.read(args.layer, args.table, limit=args.limit, **kw)
            meta = store.put_frame(df, "table", params={"lake": f"{args.layer}/{args.table}", "version": args.version},
                                   description=f"lake {args.layer}.{args.table}" + (f" @v{args.version}" if args.version is not None else ""),
                                   session_id=run.session_id)
            return ToolResult(summary={"handle": meta.id, "rows": len(df), "columns": list(map(str, df.columns))[:60],
                                       "preview": records(df, 5)}, artifacts=[meta.id])

        class HistArgs(BaseModel):
            layer: Literal["bronze", "silver", "gold"]
            table: str
            limit: int = 20

        @tool("lake_history", risk=Risk.READ, concurrency_safe=True)
        def lake_history(args: HistArgs, run: ToolRunContext) -> ToolResult:
            """Version history of a lakehouse table (Delta log): versions, operations, row metrics, and the harness
            audit trail (which batches / runs produced each change)."""
            t = lake.table(args.layer, args.table)
            hist = conn.history(t, args.limit) if "history" in conn.capabilities else []
            audit = lake.audit_log(table=t, limit=args.limit)
            return ToolResult(summary={"table": t, "delta_history": hist, "audit": records(audit, args.limit)})

        class DiffArgs(BaseModel):
            layer: Literal["bronze", "silver", "gold"] = "silver"
            table: str
            from_version: int
            to_version: int | None = None

        @tool("lake_diff", risk=Risk.READ)
        def lake_diff(args: DiffArgs, run: ToolRunContext) -> ToolResult:
            """Compare two versions of a table (time travel): rows added, removed and changed — e.g. which history a
            source system restated between two loads."""
            return ToolResult(summary=lake.diff(args.layer, args.table, args.from_version, args.to_version))

        for t in (lake_overview, lake_ingest_bronze, lake_build_silver, lake_publish_gold, lake_read, lake_history, lake_diff):
            ctx.track(ctx.tools.register(t))
