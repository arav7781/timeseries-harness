"""Playbooks plugin: provides ``ctx.playbooks`` and the run_playbook / list_playbooks tools."""

from __future__ import annotations

from typing import Any

from pydantic import BaseModel, Field

from tsharness.core.tools.definition import Risk, ToolResult, ToolRunContext, tool
from tsharness.kernel.context import Context
from tsharness.kernel.effects import Disposer
from tsharness.kernel.plugin import Plugin
from tsharness.playbooks.base import PlaybookService
from tsharness.playbooks.builtin import BUILTIN


class PlaybooksPlugin(Plugin):
    name = "playbooks"
    inject = ("tools",)
    optional = ("sessions",)
    provides = ("playbooks",)
    description = "Deterministic playbooks (weekly_forecast, medallion_refresh, ...) runnable by CLI, API, agents or MCP."

    def apply(self, ctx: Context, config: Any) -> None:
        svc = PlaybookService(ctx)
        for pb in BUILTIN:
            ctx.track(svc.register(pb))
        ctx.provide("playbooks", svc)
        sections = ctx.state.setdefault("prompt_sections", {})
        sections["current_plan"] = svc.prompt_section
        ctx.track(Disposer(lambda: sections.pop("current_plan", None), label="prompt:current_plan"))

        class RunArgs(BaseModel):
            name: str = Field(description="Playbook name, e.g. weekly_forecast")
            params: dict[str, Any] = Field(default_factory=dict, description="Playbook parameters (see list_playbooks)")

        @tool("run_playbook", risk=Risk.COMPUTE, timeout_s=7200)
        async def run_playbook(args: RunArgs, run: ToolRunContext) -> ToolResult:
            """Run a deterministic end-to-end playbook (same tools, fixed order, full lineage). Prefer this for standard
            runs like 'forecast next 12 weeks and recommend orders'. Returns all handles and headline numbers."""
            session = ctx.sessions.open(run.session_id) if run.session_id and ctx.has("sessions") else None
            res = await svc.run(args.name, args.params, session=session, agent=run.agent or "playbook")
            arts = [v for v in (res.get("result") or {}).values() if isinstance(v, str) and "_" in v and len(v) <= 16]
            return ToolResult(summary=res, artifacts=arts, is_error=res["status"] != "ok")

        @tool("list_playbooks", risk=Risk.READ, concurrency_safe=True)
        def list_playbooks(args: BaseModel, run: ToolRunContext) -> ToolResult:
            """List available playbooks, their steps and parameters."""
            return ToolResult(summary={"playbooks": svc.list()})

        for t in (run_playbook, list_playbooks):
            ctx.track(ctx.tools.register(t))
