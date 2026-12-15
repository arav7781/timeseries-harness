"""Run reports: ``build_report`` turns a planning run (its summary numbers and artifact handles) into one Markdown
report artifact. Playbooks call it as their last step; the agent can call it too. Every number in the report is
copied from a tool result, and the closing table traces each handle to its artifact, so a reader can check any
figure without rerunning the plan."""

from __future__ import annotations

import io
import math
from datetime import UTC, datetime
from typing import Any

import pandas as pd
from pydantic import BaseModel, Field

from tsharness.core.tools.definition import Risk, ToolResult, ToolRunContext, tool
from tsharness.kernel.context import Context
from tsharness.kernel.plugin import Plugin

# summary key -> label, in the order the headline shows them
HEADLINE = [
    ("forecast_total", "Forecast total (the plan acts on this)"),
    ("forecast_total_before_reconciliation", "Forecast total before reconciliation"),
    ("dq_score_before", "Data quality score before fixes"),
    ("dq_score_after", "Data quality score after fixes"),
    ("coherence_gap_before", "Largest hierarchy gap before reconciliation"),
    ("coherence_gap_after", "Largest hierarchy gap after reconciliation"),
]
# handle key -> section title for the detail tables (top rows of each artifact)
DETAIL = [
    ("leaderboard_handle", "Model leaderboard (backtest)"),
    ("issues_after_handle", "Data issues still open after fixes"),
    ("policy_handle", "Inventory policy (first rows)"),
]
MAX_ROWS = 10


def _num(v: Any) -> str:
    if isinstance(v, bool) or v is None:
        return "—" if v is None else ("yes" if v else "no")
    if isinstance(v, int):
        return f"{v:,}"
    if isinstance(v, float):
        if math.isnan(v) or math.isinf(v):
            return "—"
        return f"{v:,.0f}" if abs(v) >= 1000 else f"{v:,.3g}" if abs(v) < 1 else f"{v:,.2f}"
    return str(v)


def _cell(v: Any) -> str:
    return _num(v).replace("|", "\\|").replace("\n", " ")[:120]


def _table(rows: list[dict[str, Any]], cols: list[str] | None = None, n: int = MAX_ROWS) -> str:
    if not rows:
        return "_none_\n"
    cols = cols or list(dict.fromkeys(k for r in rows for k in r))[:8]
    out = ["| " + " | ".join(cols) + " |", "|" + "---|" * len(cols)]
    out += ["| " + " | ".join(_cell(r.get(c)) for c in cols) + " |" for r in rows[:n]]
    if len(rows) > n:
        out.append(f"\n_{len(rows) - n} more rows in the artifact._")
    return "\n".join(out) + "\n"


def _kv(d: dict[str, Any]) -> str:
    rows = [{"item": str(k).replace("_", " "), "value": v} for k, v in d.items() if not isinstance(v, (dict, list))]
    return _table(rows, ["item", "value"])


def _frame_rows(store: Any, handle: str, n: int) -> list[dict[str, Any]] | None:
    try:
        m = store.meta(handle)
        if m.format == "parquet":
            df = store.get_frame(handle).head(n + 1)
            return [{k: (None if isinstance(v, float) and pd.isna(v) else v) for k, v in r.items()} for r in df.to_dict("records")]
        if m.format == "json":
            obj = store.get_json(handle)
            items = obj if isinstance(obj, list) else next((v for v in obj.values() if isinstance(v, list)), None) if isinstance(obj, dict) else None
            return [r for r in items if isinstance(r, dict)] if items else None
    except Exception:  # noqa: BLE001 - a report never fails because one artifact is unreadable; it says so instead
        return None
    return None


def render_report(title: str, summary: dict[str, Any], handles: dict[str, str], store: Any, max_rows: int = MAX_ROWS) -> str:
    """Markdown run report. Pure function of its inputs plus the artifacts the handles point to."""
    now = datetime.now(UTC).strftime("%Y-%m-%d %H:%M UTC")
    buf = io.StringIO()
    w = buf.write
    w(f"# {title}\n\nGenerated {now}. Every number comes from a tool result; the table at the end traces each handle to its artifact.\n\n")
    head = [{"measure": label, "value": summary[k]} for k, label in HEADLINE if summary.get(k) is not None]
    hz = summary.get("horizon") or {}
    if hz.get("start") or hz.get("h"):
        head.append({"measure": "Forecast horizon", "value": f"{hz.get('h', '?')} periods, {hz.get('start', '?')} → {hz.get('end', '?')}"})
    if head:
        w("## Headline\n\n" + _table(head, ["measure", "value"]) + "\n")
    evb = summary.get("ensemble_vs_baseline")
    if isinstance(evb, dict) and evb:
        w("## Model accuracy vs the seasonal-naive baseline\n\n" + _kv(evb) + "\n")
    for key, label in (("inventory", "Inventory"), ("service_level_check", "Service level check (simulation)")):
        d = summary.get(key)
        if isinstance(d, dict) and any(v is not None for v in d.values()):
            flat = {k: v for k, v in d.items() if not isinstance(v, dict)}
            for k, v in d.items():
                if isinstance(v, dict):
                    flat.update({f"{k}: {kk}": vv for kk, vv in v.items()})
            w(f"## {label}\n\n" + _kv(flat) + "\n")
    exc = summary.get("exceptions")
    if isinstance(exc, list) and exc:
        cols = [c for c in ("severity", "kind", "series", "title", "suggested_action") if any(c in r for r in exc if isinstance(r, dict))]
        w(f"## Exceptions for planners ({len(exc)})\n\n" + _table([r for r in exc if isinstance(r, dict)], cols or None, max_rows) + "\n")
    elif isinstance(exc, dict) and exc:
        w("## Exceptions for planners\n\n" + _kv(exc) + "\n")
    for key, label in DETAIL:
        h = handles.get(key)
        if not h:
            continue
        rows = _frame_rows(store, h, max_rows)
        w(f"## {label}\n\n" + (_table(rows, n=max_rows) if rows is not None else f"_could not read `{h}`_\n") + "\n")
    stages = {k: v for k, v in summary.items() if k in ("bronze", "silver", "gold") and isinstance(v, dict)}
    for k, v in stages.items():
        w(f"## Lakehouse: {k}\n\n" + _kv(v) + "\n")
    trace = []
    for k, h in handles.items():
        try:
            m = store.meta(h)
            trace.append({"what": k.removesuffix("_handle").replace("_", " "), "handle": h, "kind": m.kind, "description": m.description})
        except Exception:  # noqa: BLE001
            trace.append({"what": k.removesuffix("_handle").replace("_", " "), "handle": h, "kind": "missing", "description": "not in the artifact store"})
    if trace:
        w("## Where each number comes from\n\n" + _table(trace, ["what", "handle", "kind", "description"]))
    return buf.getvalue()


class ReportPlugin(Plugin):
    name = "tools.report"
    inject = ("tools", "artifacts")
    description = "Run reports: build_report writes one Markdown report per planning run (headline, accuracy, inventory, exceptions, lineage)."

    class Config(BaseModel):
        max_rows: int = Field(default=10, ge=3, le=100, description="Rows shown per detail table")

    def apply(self, ctx: Context, config: Config) -> None:
        store = ctx.artifacts

        class ReportArgs(BaseModel):
            title: str = Field(description="Report title, e.g. 'Planning run pb_1234'")
            handles: dict[str, str] = Field(default_factory=dict, description="Artifact handles by role, e.g. {'forecast_handle': 'fc_…'}")
            summary: dict[str, Any] = Field(default_factory=dict, description="Run summary numbers (playbook output without handles)")

        @tool(risk=Risk.COMPUTE, args=ReportArgs, tags={"report"},
              description="Write a Markdown run report from a planning run's summary and artifact handles; returns the report handle.")
        def build_report(args: ReportArgs, run: ToolRunContext) -> ToolResult:
            known = {k: h for k, h in args.handles.items() if isinstance(h, str) and store.exists(h)}
            text = render_report(args.title, args.summary, args.handles, store, config.max_rows)
            meta = store.put_text(text, kind="report", ext="md", parents=list(known.values()), params={"title": args.title},
                                  description=args.title, session_id=run.session_id)
            sections = [ln[3:] for ln in text.splitlines() if ln.startswith("## ")]
            return ToolResult(summary={"report_handle": meta.id, "sections": sections, "chars": len(text),
                                       "missing_handles": sorted(set(args.handles) - set(known))}, artifacts=[meta.id])

        ctx.track(ctx.tools.register(build_report))
