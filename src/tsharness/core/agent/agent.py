"""Agent definitions + the agent loop + subagent delegation (``ctx.agents``).

Terms (as in DeepSeek Harness): a *step* is one model request plus the tool calls it makes; a *turn* is the
sequence of steps that answers one user message.

Loop per step:
  derive messages from the log -> maybe compact -> ``agent/pre-step`` (waterfall over GenerateOptions)
  -> stream from the LLM (``agent/delta`` events for live UIs) -> log the assistant message
  -> run tool calls (concurrency-safe ones in parallel) -> log every tool_result -> next step.
At turn end the final text is checked by the numeric verifier; in strict mode the agent gets one chance to
revise any number it cannot trace to a tool result. The revision streams on ``agent/delta`` like any step, so
``agent/revision`` is emitted first: a live view must drop the answer it streamed so far, not append the new one.
"""

from __future__ import annotations

import asyncio
import datetime as dt
import json
import logging
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from pydantic import BaseModel, Field

from tsharness.core.agent.compaction import compact
from tsharness.core.session.derive import derive_messages, estimate_tokens
from tsharness.core.session.log import Session
from tsharness.core.skills.loader import parse_frontmatter
from tsharness.core.tools.definition import ToolDefinition, ToolResult, ToolRunContext
from tsharness.core.verify.numeric_verifier import verify_text
from tsharness.kernel.effects import Disposer
from tsharness.kernel.errors import HarnessError
from tsharness.llm.base import AssistantMessage, GenerateOptions, LlmFailure, StreamChunk, ToolCall, assemble

log = logging.getLogger("tsharness.agent")

HARNESS_RULES = """\
## Operating rules (TimeSeries Harness)
- You orchestrate; code computes. Never invent, estimate or recall numbers: every figure you state must come
  from a tool result in this session. Cite the artifact handle (e.g. fc_1a2b3c4d5e) next to key numbers.
- Data lives in artifacts. Pass handles between tools; never ask for or paste raw tables.
- Fix data problems before forecasting. Never select models on the test/holdout window.
- If a tool is denied or needs approval, do not retry it; tell the user what needs approval and why.
- When a standard end-to-end run fits the request, prefer the run_playbook tool.
- Final answers: short executive summary, key numbers with handles, risks/exceptions, recommended next actions.
"""


class AgentDefinition(BaseModel):
    name: str
    description: str = ""
    tools: list[str] = Field(default_factory=lambda: ["*"])
    exclude_tools: list[str] = Field(default_factory=list)
    subagents: list[str] = Field(default_factory=list)
    max_steps: int = 25
    model: str | None = None
    temperature: float | None = None
    prompt: str = ""

    @classmethod
    def from_markdown(cls, text: str, *, default_name: str = "") -> AgentDefinition:
        meta, body = parse_frontmatter(text)
        meta.setdefault("name", default_name)
        return cls(**meta, prompt=body.strip())


class AgentConfig(BaseModel):
    default_agent: str = "orchestrator"
    max_context_tokens: int = 48000
    keep_last_steps: int = 2
    llm_retries: int = 2
    verify_numbers: bool = True
    strict_numbers: bool = True
    verify_ignore_below: float = 12
    max_delegation_depth: int = 2
    echo_reasoning: bool = False
    tool_result_max_chars: int = 12000
    definitions_dirs: list[str] = Field(default_factory=list)


@dataclass
class TurnResult:
    session_id: str
    agent: str
    text: str
    steps: int = 0
    tool_calls: int = 0
    artifacts: list[str] = field(default_factory=list)
    verification: dict[str, Any] = field(default_factory=dict)
    usage: dict[str, int] = field(default_factory=dict)
    error: str | None = None


class AgentManager:
    def __init__(self, ctx: Any, config: AgentConfig) -> None:
        self.ctx = ctx
        self.config = config
        self._defs: dict[str, AgentDefinition] = {}
        self._locks: dict[str, asyncio.Lock] = {}

    # -- definitions --------------------------------------------------------------------------------
    def register(self, d: AgentDefinition) -> Disposer:
        prev = self._defs.get(d.name)
        self._defs[d.name] = d

        def _off() -> None:
            if self._defs.get(d.name) is d:
                if prev is not None:
                    self._defs[d.name] = prev
                else:
                    del self._defs[d.name]

        return Disposer(_off, label=f"agent:{d.name}")

    def load_dir(self, d: Path) -> list[Disposer]:
        out = []
        if d.exists():
            for p in sorted(d.glob("*.md")):
                out.append(self.register(AgentDefinition.from_markdown(p.read_text(), default_name=p.stem)))
        return out

    def get(self, name: str | None = None) -> AgentDefinition:
        name = name or self.config.default_agent
        if name not in self._defs:
            raise HarnessError(f"unknown agent '{name}' (known: {sorted(self._defs)})", code="UNKNOWN_AGENT")
        return self._defs[name]

    def list(self) -> list[AgentDefinition]:
        return sorted(self._defs.values(), key=lambda d: d.name)

    # -- prompt -------------------------------------------------------------------------------------
    def system_prompt(self, d: AgentDefinition) -> str:
        parts = [d.prompt.strip(), HARNESS_RULES]
        if d.subagents:
            lines = []
            for s in d.subagents:
                if s in self._defs:
                    lines.append(f"- {s}: {self._defs[s].description}")
            parts.append("## Specialists you can delegate to (delegate tool)\n" + "\n".join(lines))
        if self.ctx.has("skills"):
            cat = self.ctx.skills.catalog(d.name)
            if cat:
                parts.append(cat)
        parts.append(self.context_text(d))
        parts.append(f"Today's date: {dt.date.today().isoformat()}")
        return "\n\n".join(p for p in parts if p)

    def context_text(self, d: AgentDefinition) -> str:
        """Dynamic context sections registered by plugins (e.g. the current plan). Logged into the session when they
        change (model-visible means logged), so the numeric verifier can trace numbers the agent quotes from them."""
        out = []
        for section in self.ctx.state.get("prompt_sections", {}).values():
            try:
                txt = section(d) if callable(section) else str(section)
            except Exception:  # noqa: BLE001
                txt = ""
            if txt:
                out.append(txt)
        return "\n\n".join(out)

    def offered_tools(self, d: AgentDefinition) -> list[ToolDefinition]:
        tools = self.ctx.tools.select(d.tools, exclude=d.exclude_tools)
        names = {t.name for t in tools}
        if d.subagents and "delegate" not in names and self.ctx.tools.select(["delegate"]):
            tools.append(self.ctx.tools.get("delegate"))
        if not d.subagents:
            tools = [t for t in tools if t.name != "delegate"]
        return tools

    # -- loop ---------------------------------------------------------------------------------------
    async def run_turn(self, session: Session, text: str, *, agent: str | None = None, depth: int = 0) -> TurnResult:
        lock = self._locks.setdefault(session.id, asyncio.Lock())
        async with lock:
            return await self._run_turn(session, text, agent=agent or session.meta.agent, depth=depth)

    async def _run_turn(self, session: Session, text: str, *, agent: str, depth: int) -> TurnResult:
        d = self.get(agent)
        cfg = self.config
        events = self.ctx.events
        result = TurnResult(session_id=session.id, agent=d.name, text="")
        session.append("turn_start", {"agent": d.name})
        ctx_txt = self.context_text(d)
        if ctx_txt:
            prev = session.last("context")
            if prev is None or prev.data.get("text") != ctx_txt:
                session.append("context", {"text": ctx_txt})
        session.append("user_message", {"text": text})
        await events.emit("turn/start", session, d)
        tools = self.offered_tools(d)
        offered = {t.name for t in tools}
        schemas = self.ctx.tools.schemas(tools)
        system = self.system_prompt(d)
        final: AssistantMessage | None = None
        forced_final = False
        try:
            for step in range(d.max_steps + 1):
                last_step = step == d.max_steps
                if last_step:
                    session.append("notice", {"text": "Step budget exhausted. Give your final answer now, without tools."})
                    forced_final = True
                msg = await self._step(session, d, system, [] if last_step else schemas, result)
                result.steps += 1
                calls = msg.tool_calls if not last_step else []
                session.append(
                    "assistant_message",
                    {
                        "text": msg.text,
                        "reasoning": msg.reasoning if cfg.echo_reasoning else "",
                        "tool_calls": [{"id": c.id, "name": c.name, "arguments": c.arguments} for c in calls],
                        "model": msg.model,
                        "usage": msg.usage,
                        **({"provider_state": msg.provider_state} if msg.provider_state else {}),
                    },
                )
                if not calls:
                    final = msg
                    break
                await self._run_tools(session, d, calls, offered, result, depth)
            text_out = final.text if final else ""
            if cfg.verify_numbers and text_out:
                text_out = await self._verify(session, d, system, text_out, result)
            result.text = text_out
        except LlmFailure as e:
            result.error = f"{e.code}: {e}"
            result.text = f"[LLM error {e.code}] {e}"
            session.append("notice", {"text": result.text, "level": "error"})
        session.append("turn_end", {"agent": d.name, "steps": result.steps, "forced_final": forced_final, "error": result.error})
        await events.emit("turn/end", session, result)
        return result

    async def _step(
        self, session: Session, d: AgentDefinition, system: str, schemas: list[Any], result: TurnResult
    ) -> AssistantMessage:
        cfg = self.config
        attempts = 0
        while True:
            msgs = derive_messages(session, system, echo_reasoning=cfg.echo_reasoning)
            if estimate_tokens(msgs) > cfg.max_context_tokens and compact(session, cfg.keep_last_steps):
                msgs = derive_messages(session, system, echo_reasoning=cfg.echo_reasoning)
            adapter, model = self.ctx.llm.resolve(d.model)
            opts = GenerateOptions(
                messages=msgs, model=model, tools=schemas, tool_choice="auto" if schemas else "none",
                temperature=d.temperature,
            )
            opts = await self.ctx.events.waterfall("agent/pre-step", opts, session, d)

            def on_chunk(ch: StreamChunk, _sid: str = session.id) -> None:
                self.ctx.events.emit_nowait("agent/delta", _sid, d.name, ch)

            try:
                msg = await assemble(adapter.stream(opts), on_chunk)
                msg.model = msg.model or model
                for k, v in msg.usage.items():
                    result.usage[k] = result.usage.get(k, 0) + v
                if not msg.text and not msg.tool_calls:
                    raise LlmFailure("model returned an empty response", code="EMPTY_RESPONSE")
                return msg
            except LlmFailure as e:
                attempts += 1
                if e.code == "CONTEXT_WINDOW_EXCEEDED" and attempts <= cfg.llm_retries:
                    if not compact(session, 1):
                        raise
                    continue
                if e.retryable and attempts <= cfg.llm_retries:
                    await asyncio.sleep(min(8.0, 1.5**attempts))
                    continue
                raise

    async def _run_tools(
        self, session: Session, d: AgentDefinition, calls: list[ToolCall], offered: set[str], result: TurnResult, depth: int
    ) -> None:
        tools = self.ctx.tools

        def run_ctx(c: ToolCall) -> ToolRunContext:
            return ToolRunContext(ctx=self.ctx, session_id=session.id, agent=d.name, call_id=c.id, depth=depth)

        results: dict[str, ToolResult] = {}

        def is_safe(c: ToolCall) -> bool:
            try:
                return tools.get(c.name).concurrency_safe
            except HarnessError:
                return True

        safe = [c for c in calls if is_safe(c)]
        unsafe = [c for c in calls if not is_safe(c)]
        if safe:
            outs = await asyncio.gather(*(tools.execute(c, run_ctx(c), offered=offered) for c in safe))
            results.update({c.id: r for c, r in zip(safe, outs)})
        for c in unsafe:
            results[c.id] = await tools.execute(c, run_ctx(c), offered=offered)
        for c in calls:  # log in call order, all together
            r = results[c.id]
            result.tool_calls += 1
            result.artifacts.extend(a for a in r.artifacts if a not in result.artifacts)
            content = r.to_content(self.config.tool_result_max_chars)
            ev = {"tool_call_id": c.id, "name": c.name, "content": content, "is_error": r.is_error, "artifacts": r.artifacts, "display": r.display}
            if content.endswith('chars]"') and not r.is_error:
                # the model saw a truncated result; keep the full summary for interfaces that redraw it (never sent to the model)
                full = json.dumps(r.summary, default=str, ensure_ascii=False)
                if len(full) < 300_000:
                    ev["view"] = json.loads(full)
            session.append("tool_result", ev)

    @staticmethod
    def _turn_narration(session: Session) -> str:
        """Text the model wrote alongside tool calls in the current turn (shown to the user before the final answer)."""
        starts = [i for i, e in enumerate(session.events) if e.type == "turn_start"]
        evs = session.events[starts[-1]:] if starts else session.events
        return "\n".join(e.data.get("text") or "" for e in evs
                         if e.type == "assistant_message" and e.data.get("tool_calls") and e.data.get("text"))

    def _evidence(self, session: Session) -> list[str]:
        ev: list[str] = []
        for e in session.events:
            if e.type == "tool_result":
                ev.append(e.data.get("content", ""))
            elif e.type == "user_message":
                ev.append(e.data.get("text", ""))
            elif e.type == "compaction":
                ev.append(e.data.get("summary", ""))
            elif e.type == "context":
                ev.append(e.data.get("text", ""))
        return ev

    async def _verify(self, session: Session, d: AgentDefinition, system: str, text: str, result: TurnResult) -> str:
        cfg = self.config
        rep = verify_text(text, self._evidence(session), ignore_below=cfg.verify_ignore_below)
        if not rep.ok and cfg.strict_numbers:
            session.append(
                "notice",
                {
                    "text": "Numeric verification failed for: "
                    + ", ".join(rep.unverified[:30])
                    + ". These numbers do not appear in any tool result. Rewrite your final answer using only "
                    "numbers from tool results (or remove them). Do not call tools. Reply with the complete corrected "
                    "answer exactly as the user should read it: do not mention this check, apologize or describe the change.",
                    "level": "warning",
                },
            )
            # the rewrite replaces the answer already streamed; without this marker every agent/delta listener
            # (web UI, CLI) runs the rewrite on after the original, the whole answer twice
            await self.ctx.events.emit("agent/revision", session.id, d.name, list(rep.unverified))
            msg = await self._step(session, d, system, [], result)
            session.append("assistant_message", {"text": msg.text, "tool_calls": [], "model": msg.model, "usage": msg.usage, "revision": True,
                                                 **({"provider_state": msg.provider_state} if msg.provider_state else {})})
            result.steps += 1
            if msg.text:
                text = msg.text
                rep = verify_text(text, self._evidence(session), ignore_below=cfg.verify_ignore_below)
        # narration between tool calls is shown to the user too; it cannot be revised, but what it claims is checked
        narration = self._turn_narration(session)
        if narration:
            nrep = verify_text(narration, self._evidence(session), ignore_below=cfg.verify_ignore_below)
            rep.total += nrep.total
            rep.verified += nrep.verified
            rep.unverified += [u for u in nrep.unverified if u not in rep.unverified]
        if not rep.ok:
            text += "\n\n⚠️ Unverified numbers (not found in any tool output): " + ", ".join(rep.unverified[:20])
        result.verification = rep.to_dict()
        session.append("verification", rep.to_dict())
        return text

    # -- delegation ---------------------------------------------------------------------------------
    async def delegate(
        self, parent_session_id: str | None, parent_agent: str | None, agent: str, task: str, depth: int
    ) -> TurnResult:
        if parent_agent:
            parent = self.get(parent_agent)
            if agent not in parent.subagents:
                raise HarnessError(f"agent '{parent_agent}' cannot delegate to '{agent}' (allowed: {parent.subagents})", code="DELEGATION_DENIED")
        if depth >= self.config.max_delegation_depth:
            raise HarnessError("maximum delegation depth reached", code="DELEGATION_DEPTH")
        child = self.ctx.sessions.create(agent=agent, title=task[:80], parent_id=parent_session_id)
        if parent_session_id:
            try:
                self.ctx.sessions.open(parent_session_id).append("subagent", {"child_session": child.id, "agent": agent, "task": task})
            except KeyError:
                pass
        return await self.run_turn(child, task, agent=agent, depth=depth + 1)
