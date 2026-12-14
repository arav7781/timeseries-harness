"""Governance, automation and knowledge plugins.

- ``governance``: tamper-evident audit trail of every tool call / approval / case / rule; agent profiles in plain
  language with compiled guardrails and autonomy levels (enforced at ``tools/guard`` and through an approval
  decider); trust metrics that recommend promoting or demoting an agent's autonomy.
- ``automation``: event → action rules that run tools / playbooks / agents through the same governed pipeline.
- ``knowledge``: searchable policies / SOPs / decision criteria that agents cite.
- ``llm.router``: task-class → model routing (``task:reasoning``, ``task:extract`` ...).
"""

from __future__ import annotations

import json
import time
from pathlib import Path
from typing import Any

import yaml
from pydantic import BaseModel, Field

from tsharness.core.agent.agent import AgentDefinition
from tsharness.core.tools.definition import Risk, ToolResult, ToolRunContext, tool
from tsharness.governance.audit import AuditLog, digest
from tsharness.governance.knowledge import KnowledgeBase, KnowledgeDoc
from tsharness.governance.profiles import (
    AUTONOMY_DESCRIPTIONS,
    AgentProfile,
    TrustLedger,
    autonomy_allows,
    compile_profile,
    evaluate,
)
from tsharness.kernel.context import Context
from tsharness.kernel.plugin import Plugin
from tsharness.network.rules import DEFAULT_RULES, Action, Rule, RulesEngine

PKG = Path(__file__).resolve().parent.parent


class GovernanceService:
    def __init__(self, ctx: Any, root: Path) -> None:
        self.ctx = ctx
        self.root = root
        self.audit = AuditLog(root / "audit.jsonl")
        self.trust = TrustLedger(root / "trust.json")
        self.path = root / "profiles.json"
        self.profiles: dict[str, AgentProfile] = {}
        self._agent_disposers: dict[str, Any] = {}
        self.compile_reports: dict[str, list[dict[str, Any]]] = {}

    def save(self) -> None:
        self.root.mkdir(parents=True, exist_ok=True)
        self.path.write_text(json.dumps([p.model_dump() for p in self.profiles.values()], indent=1, default=str))

    def put(self, p: AgentProfile, actor: str = "system", persist: bool = True) -> tuple[AgentProfile, list[dict[str, Any]]]:
        p, report = compile_profile(p)
        self.profiles[p.name] = p
        self.compile_reports[p.name] = report
        if self.ctx.has("agents"):
            if p.name in self._agent_disposers:
                self._agent_disposers.pop(p.name).dispose()
            try:
                self.ctx.agents.get(p.name)
                exists = True
            except Exception:  # noqa: BLE001
                exists = False
            if not exists:
                d = AgentDefinition(name=p.name, description=p.description or p.intent, tools=p.tools, exclude_tools=p.exclude_tools,
                                    max_steps=p.max_steps, model=p.model, prompt=p.system_prompt())
                self._agent_disposers[p.name] = self.ctx.agents.register(d)
        if persist:
            self.save()
            self.audit.append(actor, "governance.profile", p.name, {"autonomy": p.autonomy, "rules": p.rules,
                                                                     "guardrails": [g.model_dump() for g in p.guardrails]})
        return p, report

    def agent_kpis(self) -> list[dict[str, Any]]:
        return [self.trust.report(p) for p in self.profiles.values()]


class GovernancePlugin(Plugin):
    name = "governance"
    inject = ("tools", "approvals")
    optional = ("agents", "sessions")
    provides = ("governance",)
    description = "Audit trail (hash chain), agent profiles with enforced guardrails and autonomy levels, trust metrics."

    class Config(BaseModel):
        root: str | None = None
        builtin_profiles: bool = True
        audit_reads: bool = False

    def apply(self, ctx: Context, config: Config) -> None:
        root = Path(config.root) if config.root else Path(ctx.state.get("home", ".tsh")) / "governance"
        gov = GovernanceService(ctx, root)
        ctx.provide("governance", gov)
        if config.builtin_profiles:
            for f in sorted((PKG / "governance" / "profiles").glob("*.yaml")):
                gov.put(AgentProfile.model_validate(yaml.safe_load(f.read_text())), persist=False)
        if gov.path.exists():
            for d in json.loads(gov.path.read_text()):
                gov.put(AgentProfile.model_validate(d), persist=False)

        # ---- enforcement ---------------------------------------------------------------------------------------
        def guard(t: Any, args: Any, run: ToolRunContext) -> dict[str, Any] | None:
            p = gov.profiles.get(run.agent or "")
            if p is None:
                return None
            facts = args.model_dump(mode="json")
            if t.facts:
                try:
                    facts.update(t.facts(args, ctx))
                except Exception as e:  # noqa: BLE001 - facts failing must not open a hole
                    return {"decision": "ask", "reason": f"could not evaluate guardrail facts ({e})"}
            verdict = evaluate(p, t.name, t.risk.value, t.tags, facts)
            if verdict:
                kind = "guardrail_blocked" if verdict["decision"] == "deny" else "guardrail_escalated"
                if verdict["by"].startswith("guardrail"):
                    gov.trust.bump(p.name, kind)
                gov.audit.append(f"agent:{p.name}", f"guard.{verdict['decision']}", t.name,
                                 {"reason": verdict["reason"], "by": verdict["by"], "facts": {k: v for k, v in facts.items() if k in
                                                                                              ("value", "partners", "documents", "held", "validation_errors", "non_contract_lines")}})
            return verdict

        ctx.track(ctx.events.on("tools/guard", guard, priority=100, owner=self.name))

        def decider(req: Any) -> bool | None:
            p = gov.profiles.get(req.agent or "")
            if p is None:
                return None
            try:
                tags = ctx.tools.get(req.tool).tags
            except Exception:  # noqa: BLE001
                tags = frozenset()
            return autonomy_allows(p, req.risk, tags)

        ctx.track(ctx.approvals.add_decider("autonomy", decider))

        # ---- audit + trust from events ------------------------------------------------------------------------
        def on_result(call: Any, result: Any, run: Any, seconds: float) -> None:
            if run.agent in gov.profiles:
                gov.trust.bump(run.agent, "tool_calls")
                if result.is_error:
                    gov.trust.bump(run.agent, "tool_errors")
            try:
                risk = ctx.tools.get(call.name).risk.value
            except Exception:  # noqa: BLE001
                risk = "unknown"
            if risk == "read" and not config.audit_reads and not result.is_error:
                return
            who = run.agent or "user"
            act = who if ":" in who else (f"agent:{who}" if who not in ("playbook", "user", "api", "cli", "mcp") else who)
            gov.audit.append(act, f"tool.{call.name}", (result.artifacts or [None])[0],
                             {"risk": risk, "args_sha256": digest(call.arguments), "is_error": result.is_error,
                              "error": result.summary.get("error") if result.is_error else None, "artifacts": result.artifacts,
                              "result_sha256": digest(result.summary), "seconds": round(seconds, 3), "session": run.session_id})

        def on_approval(req: Any) -> None:
            by = req.decided_by or "?"
            human = not (by.startswith("policy:") or by.startswith("decider:"))
            if req.agent in gov.profiles:
                if by.startswith("decider:autonomy"):
                    gov.trust.bump(req.agent, "auto_executed")
                elif human:
                    gov.trust.bump(req.agent, "human_approved" if req.status == "approved" else "human_rejected")
            gov.audit.append(by if ":" in by else f"user:{by}", f"approval.{req.status}", req.tool,
                             {"request_id": req.id, "agent": req.agent, "risk": req.risk, "reason": req.reason,
                              "requires_human": getattr(req, "requires_human", False), "args_sha256": digest(req.arguments)},
                             signature={"meaning": req.status, "signer": by, "at": time.time()} if human else None)

        def on_generic(event: str) -> Any:
            def fn(payload: Any = None, *rest: Any) -> None:
                if isinstance(payload, dict):
                    gov.audit.append(str(payload.get("actor") or "system"), event,
                                     str(payload.get("case_id") or payload.get("doc_id") or payload.get("run_id") or payload.get("id") or ""),
                                     {k: v for k, v in payload.items() if k not in ("actor",)})
            return fn

        ctx.track(ctx.events.on("tool/result", on_result, owner=self.name))
        ctx.track(ctx.events.on("approval/decided", on_approval, owner=self.name))
        for ev in ("case/opened", "case/updated", "object/created", "object/updated", "playbook/end", "exception/raised", "rule/fired"):
            ctx.track(ctx.events.on(ev, on_generic(ev), owner=self.name))

        # ---- tools --------------------------------------------------------------------------------------------
        class ProfileArgs(BaseModel):
            profile: AgentProfile

        @tool("create_agent_profile", risk=Risk.WRITE, tags=("governance",))
        def create_agent_profile(args: ProfileArgs, run: ToolRunContext) -> ToolResult:
            """Create or update an agent from a plain-language profile (intent, objectives, tasks, decisions, rules,
            autonomy). Rules that match known shapes are compiled into guardrails enforced in code; the report says
            which rules are enforced and which are prompt-only."""
            p, report = gov.put(args.profile, actor=f"user:{run.agent or 'user'}")
            return ToolResult(summary={"profile": p.name, "autonomy": p.autonomy, "autonomy_meaning": AUTONOMY_DESCRIPTIONS[p.autonomy],
                                       "rules": report, "enforced": sum(r["enforced"] for r in report), "prompt_only": sum(not r["enforced"] for r in report)})

        @tool("list_agent_profiles", risk=Risk.READ, concurrency_safe=True)
        def list_agent_profiles(args: BaseModel, run: ToolRunContext) -> ToolResult:
            """List agent profiles with autonomy level, enforced guardrails and trust metrics."""
            return ToolResult(summary={"profiles": [{"name": p.name, "intent": p.intent, "autonomy": p.autonomy, "tools": p.tools,
                                                     "guardrails": [g.model_dump(exclude={"source_rule"}) for g in p.guardrails],
                                                     "rules_prompt_only": [r["rule"] for r in gov.compile_reports.get(p.name, []) if not r["enforced"]],
                                                     "trust": gov.trust.report(p)} for p in gov.profiles.values()],
                                       "autonomy_levels": AUTONOMY_DESCRIPTIONS})

        class AutonomyArgs(BaseModel):
            name: str
            autonomy: str = Field(description="supervised | assisted | autonomous")
            reason: str

        @tool("set_autonomy", risk=Risk.WRITE, tags=("governance",))
        def set_autonomy(args: AutonomyArgs, run: ToolRunContext) -> ToolResult:
            """Change an agent's autonomy level (a governance decision: needs approval and is signed in the audit trail)."""
            p = gov.profiles[args.name]
            old = p.autonomy
            p.autonomy = args.autonomy  # type: ignore[assignment]
            gov.put(p, actor=f"user:{run.agent or 'user'}")
            gov.audit.append(f"user:{run.agent or 'user'}", "governance.autonomy", p.name, {"from": old, "to": p.autonomy, "reason": args.reason})
            return ToolResult(summary={"profile": p.name, "from": old, "to": p.autonomy, "trust": gov.trust.report(p)})

        class AuditArgs(BaseModel):
            actor: str | None = None
            action: str | None = None
            target: str | None = None
            limit: int = 50

        @tool("audit_trail", risk=Risk.READ, concurrency_safe=True)
        def audit_trail(args: AuditArgs, run: ToolRunContext) -> ToolResult:
            """Query the tamper-evident audit trail (who did what, when, with which inputs/outputs) and verify its hash chain."""
            return ToolResult(summary={"verify": gov.audit.verify(), "stats": gov.audit.stats(),
                                       "records": gov.audit.query(args.actor, args.action, args.target, limit=args.limit)})

        class RunProfileArgs(BaseModel):
            name: str
            task: str

        @tool("run_agent_profile", risk=Risk.COMPUTE, timeout_s=3600)
        async def run_agent_profile(args: RunProfileArgs, run: ToolRunContext) -> ToolResult:
            """Give a task to a profiled agent; its actions are bound by its guardrails and autonomy level."""
            if not (ctx.has("agents") and ctx.has("sessions")):
                return ToolResult(summary={"error": "agents/sessions not loaded"}, is_error=True)
            s = ctx.sessions.create(agent=args.name, title=args.task[:60], parent_id=run.session_id)
            res = await ctx.agents.run_turn(s, args.task, agent=args.name, depth=run.depth + 1)
            return ToolResult(summary={"agent": args.name, "session_id": s.id, "text": res.text, "steps": res.steps,
                                       "tool_calls": res.tool_calls, "error": res.error}, artifacts=res.artifacts, is_error=bool(res.error))

        for t in (create_agent_profile, list_agent_profiles, set_autonomy, audit_trail, run_agent_profile):
            ctx.track(ctx.tools.register(t))


class AutomationPlugin(Plugin):
    name = "automation"
    inject = ("tools",)
    optional = ("playbooks", "agents", "sessions", "network", "governance")
    provides = ("rules",)
    description = "Event → action rules: run tools, playbooks or agents (through approvals and guardrails) when objects change."

    class Config(BaseModel):
        path: str | None = None
        default_rules: bool = True
        max_depth: int = 3

    def apply(self, ctx: Context, config: Config) -> None:
        path = Path(config.path) if config.path else Path(ctx.state.get("home", ".tsh")) / "automation" / "rules.json"
        subscribed: dict[str, Any] = {}

        async def executor(rule: Rule, act: Action, payload: dict[str, Any]) -> dict[str, Any]:
            who = f"rule:{rule.id}"
            ctx.events.emit_nowait("rule/fired", {"actor": who, "id": rule.id, "name": rule.name, "action": act.model_dump(exclude_none=True)})
            if act.tool:
                res = await ctx.tools.invoke(act.tool, act.args, agent=act.agent or who)
                return {**res.summary, "is_error": res.is_error}
            if act.playbook and ctx.has("playbooks"):
                out = await ctx.playbooks.run(act.playbook, act.args, agent=who)
                return {"status": out["status"], "run_id": out["run_id"], "is_error": out["status"] != "ok"}
            if act.case and ctx.has("network"):
                c, new = ctx.network.work.open(actor=who, **{k: v for k, v in act.case.items() if k != "actor"})
                return {"case_id": c.id, "new": new}
            if act.agent and ctx.has("agents") and ctx.has("sessions"):
                s = ctx.sessions.create(agent=act.agent, title=f"rule {rule.name}")
                r = await ctx.agents.run_turn(s, act.task or json.dumps(payload, default=str)[:2000], agent=act.agent)
                return {"session_id": s.id, "text": r.text[:500], "is_error": bool(r.error)}
            return {"status": "skipped", "reason": "action target not available"}

        engine = RulesEngine(path, executor=executor, max_depth=config.max_depth)
        if config.default_rules and not path.exists():
            for d in DEFAULT_RULES:
                engine.add(Rule.model_validate(d))
        ctx.provide("rules", engine)

        def subscribe() -> None:
            for ev in engine.events():
                if ev not in subscribed:
                    subscribed[ev] = ctx.track(ctx.events.on(ev, (lambda e: (lambda payload=None, *a: engine.handle(e, payload or {})))(ev),
                                                             owner=self.name))

        subscribe()

        class RuleArgs(BaseModel):
            rule: Rule

        @tool("add_rule", risk=Risk.WRITE, tags=("automation",))
        def add_rule(args: RuleArgs, run: ToolRunContext) -> ToolResult:
            """Add an automation rule: when <event> with <conditions>, run <tool | playbook | agent | case>. Actions run
            through approvals and guardrails like any other call."""
            r = engine.add(args.rule)
            subscribe()
            return ToolResult(summary={"rule": r.model_dump(), "active_events": sorted(engine.events())})

        @tool("list_rules", risk=Risk.READ, concurrency_safe=True)
        def list_rules(args: BaseModel, run: ToolRunContext) -> ToolResult:
            """List automation rules and their recent executions."""
            return ToolResult(summary={"rules": [r.model_dump() for r in engine.list()], "recent": engine.log[-30:]})

        class RemoveArgs(BaseModel):
            rule_id: str

        @tool("remove_rule", risk=Risk.WRITE, tags=("automation",))
        def remove_rule(args: RemoveArgs, run: ToolRunContext) -> ToolResult:
            """Remove an automation rule."""
            return ToolResult(summary={"removed": engine.remove(args.rule_id)})

        for t in (add_rule, list_rules, remove_rule):
            ctx.track(ctx.tools.register(t))


class KnowledgePlugin(Plugin):
    name = "knowledge"
    inject = ("tools",)
    optional = ("llm",)
    provides = ("knowledge",)
    description = "Policies, SOPs and decision criteria agents search and cite (TF-IDF; optional embeddings)."

    class Config(BaseModel):
        path: str | None = None
        builtin: bool = True
        dirs: list[str] = Field(default_factory=list)
        embeddings: dict[str, str] | None = Field(default=None, description="{route: gateway, model: text-embedding-3-large}")

    def apply(self, ctx: Context, config: Config) -> None:
        embed = None
        if config.embeddings and ctx.has("llm"):
            route, model = config.embeddings.get("route"), config.embeddings.get("model", "text-embedding-3-large")
            adapter = ctx.llm.routes().get(route or "")
            if adapter is not None and hasattr(adapter, "embed_sync"):
                embed = lambda texts: adapter.embed_sync(texts, model)  # noqa: E731
        path = Path(config.path) if config.path else Path(ctx.state.get("home", ".tsh")) / "knowledge.json"
        kb = KnowledgeBase(path, embed=embed)
        if config.builtin:
            kb.load_dir(PKG / "knowledge")
        for d in config.dirs:
            p = Path(d)
            kb.load_dir(p if p.is_absolute() else ctx.state["project_dir"] / p, source="project")
        ctx.provide("knowledge", kb)

        class SearchArgs(BaseModel):
            query: str
            k: int = 5
            kind: str | None = None

        @tool("search_knowledge", risk=Risk.READ, concurrency_safe=True)
        def search_knowledge(args: SearchArgs, run: ToolRunContext) -> ToolResult:
            """Search company policies, SOPs and decision criteria. Cite results as [title › section]."""
            return ToolResult(summary={"results": kb.search(args.query, args.k, args.kind), "documents": len(kb.docs)})

        class AddArgs(BaseModel):
            doc: KnowledgeDoc

        @tool("add_knowledge", risk=Risk.COMPUTE, tags=("knowledge",))
        def add_knowledge(args: AddArgs, run: ToolRunContext) -> ToolResult:
            """Add a policy / SOP / decision-criteria document to the knowledge base."""
            d = kb.add(args.doc)
            return ToolResult(summary={"id": d.id, "title": d.title, "documents": len(kb.docs)})

        for t in (search_knowledge, add_knowledge):
            ctx.track(ctx.tools.register(t))


class ModelRouterPlugin(Plugin):
    name = "llm.router"
    inject = ("llm", "tools")
    description = "Route each task class to the best-suited model (with fallbacks): agents use model: task:<class>."

    class Config(BaseModel):
        routes: dict[str, list[str]] = Field(default_factory=dict, description="task class -> [route:model, fallback...]")

    def apply(self, ctx: Context, config: Config) -> None:
        ctx.track(ctx.llm.set_task_routes(config.routes))

        @tool("list_model_routes", risk=Risk.READ, concurrency_safe=True)
        def list_model_routes(args: BaseModel, run: ToolRunContext) -> ToolResult:
            """Show which model serves each task class, the registered providers and how often each model was used."""
            return ToolResult(summary={"task_routes": ctx.llm.task_routes, "resolved": {t: ctx.llm.route_for(t) for t in ctx.llm.task_routes},
                                       "providers": {k: getattr(a, "provider_info", {}) for k, a in ctx.llm.routes().items()},
                                       "usage": ctx.llm.resolutions})

        ctx.track(ctx.tools.register(list_model_routes))
