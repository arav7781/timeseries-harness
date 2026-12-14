"""Data Steward tools: run data-quality checks, apply fixes (new versions + lineage), autofix, scorecard."""

from __future__ import annotations

from typing import Any

import pandas as pd
from pydantic import BaseModel, Field

from tsharness.core.tools.definition import Risk, ToolResult, ToolRunContext, tool
from tsharness.data.schema import DatasetSpec
from tsharness.kernel.context import Context
from tsharness.kernel.plugin import Plugin
from tsharness.quality import checks as _checks  # noqa: F401 - registers DEFAULT_CHECKS
from tsharness.quality.base import (
    DEFAULT_CHECKS,
    CheckContext,
    CheckRegistry,
    DQThresholds,
    Issue,
    issues_frame,
    scorecard,
)
from tsharness.quality.fixes import DESTRUCTIVE, FIXES, apply_fix, plan_autofix

FIX_DESCRIPTIONS = {
    "drop_rows": "Drop rows whose timestamp could not be parsed",
    "dedupe": "Remove exact duplicate rows; aggregate conflicting rows for the same series+period",
    "drop_future": "Drop rows dated after the as-of date",
    "resample": "Aggregate series to the dataset frequency",
    "align_periods": "Snap timestamps to the period anchor (e.g. week-ending Sunday) and merge collisions",
    "convert_uom": "Convert quantities to one unit of measure using pack sizes from the item master",
    "convert_currency": "Convert prices to one currency with the given FX rates",
    "stitch_supersession": "Move the history of superseded SKUs onto their successors",
    "clip_negatives": "Move negative quantities (returns) into a 'returns' column and set demand to 0",
    "fill_missing": "Interpolate null target values",
    "fill_gaps": "Insert missing periods (interpolate smooth series, zero-fill intermittent ones)",
    "impute_stockouts": "Replace censored zero sales during stockouts with an estimate of true demand",
    "cap_outliers": "Replace extreme non-promo values with a rolling median",
    "trim_last_period": "Drop an incomplete last period",
    "drop_series": "Remove series (e.g. discontinued items)",
}


def load_ctx_frames(store: Any, handle: str, master_handle: str | None, previous_handle: str | None,
                    contract: dict[str, Any] | None, as_of: str | None, thresholds: DQThresholds) -> tuple[pd.DataFrame, CheckContext]:
    df = store.get_frame(handle)
    spec = DatasetSpec(**(store.find_param(handle, "spec") or {}))
    cctx = CheckContext(
        spec=spec,
        thresholds=thresholds,
        master=store.get_frame(master_handle) if master_handle else None,
        previous=store.get_frame(previous_handle) if previous_handle else None,
        contract=contract,
        as_of=pd.Timestamp(as_of) if as_of else None,
    )
    return df, cctx


class QualityPlugin(Plugin):
    name = "quality"
    inject = ("tools", "artifacts")
    provides = ("dq",)
    description = "Data Steward: production data-quality checks, fixes and scorecards."

    class Config(BaseModel):
        thresholds: DQThresholds = Field(default_factory=DQThresholds)
        disabled_checks: list[str] = Field(default_factory=list)

    def apply(self, ctx: Context, config: Config) -> None:
        reg = CheckRegistry()
        for c in DEFAULT_CHECKS:
            if c.code not in config.disabled_checks:
                ctx.track(reg.add(c))
        ctx.provide("dq", reg)
        store = ctx.artifacts

        class CheckArgs(BaseModel):
            handle: str = Field(description="Dataset handle (ds_...)")
            master_handle: str | None = Field(default=None, description="Item/location master table handle (optional)")
            previous_handle: str | None = Field(default=None, description="Previous snapshot dataset handle, for restatement/schema drift")
            contract: dict[str, Any] | None = Field(default=None, description="Data contract: required, unique, columns{col:{min,max,allowed,nullable}}")
            as_of: str | None = Field(default=None, description="As-of date for freshness checks (YYYY-MM-DD)")
            families: list[str] | None = Field(default=None, description="Limit to families: schema, time, values, censoring, units, lifecycle, master, freshness, drift")

        @tool("dq_check", risk=Risk.COMPUTE, timeout_s=1800)
        def dq_check(args: CheckArgs, run: ToolRunContext) -> ToolResult:
            """Run all production data-quality checks on a dataset (duplicates, gaps, misaligned periods, negatives,
            outliers, stockout-censored demand, unit-of-measure/currency mismatches, SKU supersession, short/new/
            discontinued series, master-data orphans, freshness/late data, restatements, distribution drift).
            Returns a scorecard, the issues with severity/evidence and the suggested fix for each."""
            df, cctx = load_ctx_frames(store, args.handle, args.master_handle, args.previous_handle, args.contract,
                                       args.as_of, config.thresholds)
            issues = reg.run(df, cctx, args.families)
            card = scorecard(issues)
            parents = [h for h in (args.handle, args.master_handle, args.previous_handle) if h]
            meta = store.put_json({"scorecard": card, "issues": [i.model_dump() for i in issues]}, "issues", parents=parents,
                                  params={"dataset": args.handle}, description=f"data-quality issues for {args.handle}",
                                  session_id=run.session_id)
            for i in issues:
                ctx.events.emit_nowait("dq/issue", i, args.handle)
            return ToolResult(
                summary={
                    "issues_handle": meta.id,
                    "scorecard": card,
                    "issues": [{"code": i.code, "severity": i.severity, "message": i.message, "n_series": i.n_series,
                                "n_rows": i.n_rows, "fix": (i.fix or {}).get("action"), "auto_fix": bool((i.fix or {}).get("auto"))}
                               for i in issues],
                },
                artifacts=[meta.id],
            )

        class FixArgs(BaseModel):
            handle: str
            action: str = Field(description=f"One of: {', '.join(sorted(FIXES))}")
            params: dict[str, Any] = Field(default_factory=dict)
            master_handle: str | None = None

        @tool("dq_fix", risk=Risk.COMPUTE)
        def dq_fix(args: FixArgs, run: ToolRunContext) -> ToolResult:
            """Apply one data fix and return a NEW dataset version (the input is never modified; lineage is recorded)."""
            if args.action in DESTRUCTIVE:
                return ToolResult(summary={"error": "USE_DQ_DROP", "message": f"'{args.action}' removes data; use dq_drop (requires approval)"}, is_error=True)
            return _apply(args.handle, args.action, args.params, args.master_handle, run)

        class DropArgs(BaseModel):
            handle: str
            action: str = Field(default="drop_series", description="drop_series or drop_rows")
            params: dict[str, Any] = Field(default_factory=dict)
            reason: str = ""

        @tool("dq_drop", risk=Risk.COMPUTE, tags={"destructive"})
        def dq_drop(args: DropArgs, run: ToolRunContext) -> ToolResult:
            """Remove series or rows (destructive — requires approval). Produces a new dataset version."""
            return _apply(args.handle, args.action, args.params, None, run)

        def _apply(handle: str, action: str, params: dict[str, Any], master_handle: str | None, run: ToolRunContext) -> ToolResult:
            df = store.get_frame(handle)
            spec = DatasetSpec(**(store.find_param(handle, "spec") or {}))
            master = store.get_frame(master_handle) if master_handle else None
            out, log = apply_fix(action, df, spec, params, master)
            meta = store.put_frame(out, "dataset", parents=[h for h in (handle, master_handle) if h],
                                   params={"spec": spec.model_dump(), "fix": action, "fix_params": params},
                                   description=f"{action}: {FIX_DESCRIPTIONS.get(action, '')}", session_id=run.session_id)
            return ToolResult(summary={"handle": meta.id, "action": action, "log": log, "rows_before": len(df), "rows_after": len(out)},
                              artifacts=[meta.id])

        class AutofixArgs(BaseModel):
            handle: str
            issues_handle: str = Field(description="Issues artifact from dq_check")
            master_handle: str | None = None
            include_manual: bool = Field(default=False, description="Also apply fixes that normally need review (heuristic supersession, currency)")

        @tool("dq_autofix", risk=Risk.COMPUTE, timeout_s=1800)
        def dq_autofix(args: AutofixArgs, run: ToolRunContext) -> ToolResult:
            """Apply all safe, recommended fixes from a dq_check result in a production-safe order, producing one new
            dataset version with a full fix log. Fixes needing human review are listed, not applied."""
            data = store.get_json(args.issues_handle)
            plan = plan_autofix(data["issues"], include_manual=args.include_manual)
            df = store.get_frame(args.handle)
            spec = DatasetSpec(**(store.find_param(args.handle, "spec") or {}))
            master = store.get_frame(args.master_handle) if args.master_handle else None
            applied = []
            for step in plan:
                if step["action"] in DESTRUCTIVE:
                    continue
                df, log = apply_fix(step["action"], df, spec, step["params"], master)
                applied.append({"action": step["action"], "for_issue": step["issue"],
                                "what": FIX_DESCRIPTIONS.get(step["action"], ""), "log": log})
            pending = [{"code": i["code"], "action": (i.get("fix") or {}).get("action"), "message": i["message"]}
                       for i in data["issues"] if i.get("fix") and not i["fix"].get("auto")]
            meta = store.put_frame(df, "dataset", parents=[h for h in (args.handle, args.issues_handle, args.master_handle) if h],
                                   params={"spec": spec.model_dump(), "fix": "autofix", "steps": [a["action"] for a in applied]},
                                   description="cleaned dataset (autofix)", session_id=run.session_id)
            return ToolResult(summary={"handle": meta.id, "applied": applied, "needs_review": pending, "rows_after": len(df)},
                              artifacts=[meta.id])

        @tool("dq_list_checks", risk=Risk.READ, concurrency_safe=True)
        def dq_list_checks(args: BaseModel, run: ToolRunContext) -> ToolResult:
            """List the registered data-quality checks and available fixes."""
            return ToolResult(summary={
                "checks": [{"code": c.code, "family": c.family, "description": c.description} for c in reg.list()],
                "fixes": FIX_DESCRIPTIONS,
            })

        for t in (dq_check, dq_fix, dq_drop, dq_autofix, dq_list_checks):
            ctx.track(ctx.tools.register(t))


__all__ = ["QualityPlugin", "Issue", "issues_frame"]
