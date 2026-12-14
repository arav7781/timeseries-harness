"""Core plugins (bundle ``base``). Each one provides a service under a stable key."""

from __future__ import annotations

from pathlib import Path
from typing import Any

from pydantic import BaseModel, Field

from tsharness.core.agent.agent import AgentConfig, AgentManager
from tsharness.core.approvals.service import ApprovalPolicy, ApprovalService
from tsharness.core.artifacts.store import ArtifactStore
from tsharness.core.session.log import SessionEvent, SessionStore
from tsharness.core.skills.loader import SkillService
from tsharness.core.tools.definition import Risk, ToolResult, ToolRunContext, tool
from tsharness.core.tools.registry import ToolService
from tsharness.kernel.context import Context
from tsharness.kernel.plugin import Plugin

PKG = Path(__file__).resolve().parent.parent


class SessionsPlugin(Plugin):
    name = "core.sessions"
    provides = ("sessions",)
    description = "Append-only JSONL session log (model-visible means logged)."

    class Config(BaseModel):
        persist: bool = True

    def apply(self, ctx: Context, config: Config) -> None:
        root = ctx.state["home"] / "sessions" if config.persist else None

        def on_event(ev: SessionEvent) -> None:
            ctx.events.emit_nowait("session/event", ev)

        ctx.provide("sessions", SessionStore(root, on_event))


class ArtifactsPlugin(Plugin):
    name = "core.artifacts"
    provides = ("artifacts",)
    description = "Content-addressed artifact store with lineage."

    class Config(BaseModel):
        dir: str | None = None

    def apply(self, ctx: Context, config: Config) -> None:
        root = Path(config.dir) if config.dir else ctx.state["home"] / "artifacts"
        store = ArtifactStore(root)
        store.on_created(lambda m: ctx.events.emit_nowait("artifact/created", m))
        ctx.provide("artifacts", store)


class ToolsPlugin(Plugin):
    name = "core.tools"
    provides = ("tools", "approvals")
    description = "Tool registry, guarded execution pipeline and approval service."

    class Config(BaseModel):
        policy: ApprovalPolicy = Field(default_factory=ApprovalPolicy)

    def apply(self, ctx: Context, config: Config) -> None:
        approvals = ApprovalService(config.policy, ctx.events)
        ctx.provide("approvals", approvals)
        ctx.provide("tools", ToolService(ctx, approvals))


class SkillsPlugin(Plugin):
    name = "core.skills"
    inject = ("tools",)
    provides = ("skills",)
    description = "Markdown skills (playbook instructions) loaded on demand."

    class Config(BaseModel):
        dirs: list[str] = Field(default_factory=list)

    def apply(self, ctx: Context, config: Config) -> None:
        svc = SkillService()
        for d in svc.load_dir(PKG / "skills"):
            ctx.track(d)
        for extra in [ctx.state["project_dir"] / ".tsh" / "skills", *map(Path, config.dirs)]:
            for d in svc.load_dir(Path(extra)):
                ctx.track(d)
        ctx.provide("skills", svc)

        class LoadSkillArgs(BaseModel):
            name: str = Field(description="Skill name from the skills catalog")

        @tool("load_skill", risk=Risk.READ, concurrency_safe=True)
        def load_skill(args: LoadSkillArgs, run: ToolRunContext) -> ToolResult:
            """Load the full instructions of a skill (step-by-step playbook) by name."""
            s = svc.get(args.name)
            if s is None:
                return ToolResult(summary={"error": "UNKNOWN_SKILL", "available": [x.name for x in svc.list()]}, is_error=True)
            return ToolResult(summary={"skill": s.name, "instructions": s.body})

        ctx.track(ctx.tools.register(load_skill))


class AgentsPlugin(Plugin):
    name = "core.agents"
    inject = ("tools", "sessions", "llm")
    optional = ("skills",)
    provides = ("agents",)
    description = "Agent loop, agent definitions (markdown) and subagent delegation."
    Config = AgentConfig

    def apply(self, ctx: Context, config: AgentConfig) -> None:
        mgr = AgentManager(ctx, config)
        for d in mgr.load_dir(PKG / "agents" / "definitions"):
            ctx.track(d)
        for extra in [ctx.state["project_dir"] / ".tsh" / "agents", *map(Path, config.definitions_dirs)]:
            for d in mgr.load_dir(Path(extra)):
                ctx.track(d)
        ctx.provide("agents", mgr)

        class DelegateArgs(BaseModel):
            agent: str = Field(description="Specialist agent name (see the specialists list in your instructions)")
            task: str = Field(description="Self-contained task: goal, input artifact handles, constraints, expected output")

        @tool("delegate", risk=Risk.COMPUTE, timeout_s=3600)
        async def delegate(args: DelegateArgs, run: ToolRunContext) -> ToolResult:
            """Delegate a self-contained task to a specialist agent and get back its final answer + artifact handles."""
            res = await mgr.delegate(run.session_id, run.agent, args.agent, args.task, run.depth)
            return ToolResult(
                summary={
                    "agent": res.agent,
                    "child_session": res.session_id,
                    "answer": res.text,
                    "verification": res.verification,
                    "error": res.error,
                },
                artifacts=res.artifacts,
                is_error=bool(res.error),
            )

        ctx.track(ctx.tools.register(delegate))


class ArtifactToolsPlugin(Plugin):
    name = "core.artifact-tools"
    inject = ("tools", "artifacts")
    description = "Tools to list, preview and trace artifacts."

    def apply(self, ctx: Context, config: Any) -> None:
        store: ArtifactStore = ctx.artifacts

        class ListArgs(BaseModel):
            kind: str | None = Field(default=None, description="Filter by kind: dataset, forecast, backtest, issues, ...")
            limit: int = 30

        @tool("list_artifacts", risk=Risk.READ, concurrency_safe=True)
        def list_artifacts(args: ListArgs, run: ToolRunContext) -> ToolResult:
            """List artifacts (datasets, forecasts, reports...) with their handles, newest first."""
            items = store.list(kind=args.kind)[: args.limit]
            return ToolResult(summary={"count": len(items), "items": [m.brief() for m in items]})

        class PreviewArgs(BaseModel):
            handle: str
            rows: int = Field(default=10, le=50)

        @tool("preview_artifact", risk=Risk.READ, concurrency_safe=True)
        def preview_artifact(args: PreviewArgs, run: ToolRunContext) -> ToolResult:
            """Show metadata and the first rows of an artifact."""
            return ToolResult(summary=store.preview(args.handle, args.rows))

        class LineageArgs(BaseModel):
            handle: str

        @tool("artifact_lineage", risk=Risk.READ, concurrency_safe=True)
        def artifact_lineage(args: LineageArgs, run: ToolRunContext) -> ToolResult:
            """Trace how an artifact was produced (parents, parameters) back to the raw source."""
            return ToolResult(summary=store.lineage(args.handle))

        for t in (list_artifacts, preview_artifact, artifact_lineage):
            ctx.track(ctx.tools.register(t))
