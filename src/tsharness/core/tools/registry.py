"""Tool registry + guarded execution pipeline (``ctx.tools``).

Pipeline for one call:  offered? -> parse+validate args -> policy decision -> guards (``tools/guard``)
-> approval (``ask``) -> ``tools/pre-execute`` (emit) -> execute (thread for sync tools, timeout)
-> ``tools/post-execute`` (waterfall: may rewrite the result, e.g. redaction) -> ``tool/result`` (emit).
"""

from __future__ import annotations

import asyncio
import fnmatch
import json
import logging
import time
import uuid
from collections.abc import Iterable
from typing import Any

from pydantic import ValidationError

from tsharness.core.approvals.service import ApprovalRequest, ApprovalService, Decision
from tsharness.core.tools.definition import ToolDefinition, ToolResult, ToolRunContext
from tsharness.kernel.config import SECRETS
from tsharness.kernel.effects import Disposer
from tsharness.kernel.errors import ApprovalError, HarnessError
from tsharness.llm.base import ToolCall, ToolSchema

log = logging.getLogger("tsharness.tools")


class ToolService:
    def __init__(self, ctx: Any, approvals: ApprovalService) -> None:
        self.ctx = ctx
        self.approvals = approvals
        self._tools: dict[str, ToolDefinition] = {}

    # -- registry -----------------------------------------------------------------------------------
    def register(self, t: ToolDefinition) -> Disposer:
        if t.name in self._tools:
            raise HarnessError(f"tool '{t.name}' already registered", code="DUPLICATE_TOOL")
        self._tools[t.name] = t

        def _off() -> None:
            if self._tools.get(t.name) is t:
                del self._tools[t.name]

        return Disposer(_off, label=f"tool:{t.name}")

    def get(self, name: str) -> ToolDefinition:
        try:
            return self._tools[name]
        except KeyError:
            raise HarnessError(f"unknown tool '{name}'", code="UNKNOWN_TOOL") from None

    def all(self) -> list[ToolDefinition]:
        return sorted(self._tools.values(), key=lambda t: t.name)

    def select(self, patterns: Iterable[str] | None = None, *, exclude: Iterable[str] = ()) -> list[ToolDefinition]:
        pats = list(patterns) if patterns is not None else ["*"]
        excl = list(exclude)
        out = []
        for t in self.all():
            if any(fnmatch.fnmatch(t.name, p) for p in pats) and not any(fnmatch.fnmatch(t.name, p) for p in excl):
                out.append(t)
        return out

    @staticmethod
    def schemas(tools: Iterable[ToolDefinition]) -> list[ToolSchema]:
        out = []
        for t in tools:
            desc = t.description
            if t.guidance:
                desc += "\n" + t.guidance
            out.append(ToolSchema(name=t.name, description=desc[:4000], parameters=t.json_schema()))
        return out

    # -- execution ----------------------------------------------------------------------------------
    async def execute(
        self,
        call: ToolCall,
        run: ToolRunContext,
        *,
        offered: set[str] | None = None,
    ) -> ToolResult:
        t0 = time.time()
        try:
            result = await self._execute(call, run, offered)
        except ApprovalError as e:
            result = ToolResult(summary={"error": e.code, "message": str(e)}, is_error=True)
        except HarnessError as e:
            result = ToolResult(summary={"error": e.code, "message": str(e)}, is_error=True)
        except TimeoutError:
            result = ToolResult(summary={"error": "TIMEOUT", "message": f"tool '{call.name}' timed out"}, is_error=True)
        except Exception as e:  # noqa: BLE001
            log.exception("tool %s crashed", call.name)
            result = ToolResult(summary={"error": type(e).__name__, "message": str(e)[:2000]}, is_error=True)
        result.summary = SECRETS.redact_obj(result.summary)
        result = await self.ctx.events.waterfall("tools/post-execute", result, call, run)
        await self.ctx.events.emit("tool/result", call, result, run, time.time() - t0)
        return result

    async def _execute(self, call: ToolCall, run: ToolRunContext, offered: set[str] | None) -> ToolResult:
        if offered is not None and call.name not in offered:
            raise HarnessError(
                f"tool '{call.name}' is not available in this step (offered: {sorted(offered)[:40]})",
                code="UNKNOWN_TOOL",
            )
        t = self.get(call.name)
        try:
            raw = json.loads(call.arguments or "{}")
            if not isinstance(raw, dict):
                raise ValueError("arguments must be a JSON object")
        except (json.JSONDecodeError, ValueError) as e:
            return ToolResult(summary={"error": "INVALID_JSON", "message": f"arguments are not valid JSON: {e}"}, is_error=True)
        try:
            args = t.Args.model_validate(raw)
        except ValidationError as e:
            errs = [{"loc": ".".join(map(str, er["loc"])), "msg": er["msg"]} for er in e.errors()][:20]
            return ToolResult(summary={"error": "INVALID_ARGUMENTS", "details": errs}, is_error=True)

        decision = self.approvals.policy.decide(t.name, t.risk.value, t.tags)
        guard = await self.ctx.events.bail("tools/guard", t, args, run)
        guard_reason, human_only = "", False
        if isinstance(guard, dict):  # {"decision": "deny"|"ask", "reason": "...", "by": "guardrail:..."}
            guard_reason = str(guard.get("reason") or "")
            guard = guard.get("decision")
        if guard in (Decision.DENY, Decision.CANCEL, "deny", "cancel"):
            if guard_reason:
                raise ApprovalError(f"tool '{t.name}' blocked by guardrail: {guard_reason}", code="GUARDRAIL_BLOCKED")
            decision = Decision(guard)
        elif guard in (Decision.ASK, "ask") and decision != Decision.DENY:
            # a guard may tighten allow -> ask (never loosen); such requests always need a human
            decision, human_only = Decision.ASK, True
        if decision == Decision.DENY:
            raise ApprovalError(f"tool '{t.name}' is denied by policy", code="APPROVAL_DENIED")
        if decision == Decision.CANCEL:
            raise ApprovalError(f"tool '{t.name}' was cancelled", code="APPROVAL_CANCELLED")
        if decision == Decision.ASK:
            req = ApprovalRequest(
                session_id=run.session_id,
                agent=run.agent,
                tool=t.name,
                risk=t.risk.value,
                arguments=SECRETS.redact_obj(args.model_dump(mode="json")),
                reason=guard_reason or (f"{t.risk.value} tool" + (f" tagged {sorted(t.tags)}" if t.tags else "")),
                requires_human=human_only,
            )
            ok = await self.approvals.request(req)
            if run.session_id and self.ctx.has("sessions"):
                try:
                    self.ctx.sessions.open(run.session_id).append(
                        "approval", {"request_id": req.id, "tool": t.name, "decision": req.status, "by": req.decided_by}
                    )
                except KeyError:
                    pass
            if not ok:
                raise ApprovalError(
                    f"approval for '{t.name}' was {req.status}; do not retry the same call — explain to the user "
                    "what needs approval instead",
                    code="APPROVAL_REJECTED",
                )

        await self.ctx.events.emit("tools/pre-execute", t, args, run)
        if t.is_async:
            res = await asyncio.wait_for(t.fn(args, run), timeout=t.timeout_s)
        else:
            res = await asyncio.wait_for(asyncio.to_thread(t.fn, args, run), timeout=t.timeout_s)
        if isinstance(res, ToolResult):
            return res
        if isinstance(res, dict):
            arts = res.pop("_artifacts", []) if "_artifacts" in res else []
            return ToolResult(summary=res, artifacts=list(arts))
        return ToolResult(summary={"result": res})

    async def invoke(
        self,
        name: str,
        args: dict[str, Any] | None = None,
        *,
        session: Any | None = None,
        agent: str = "playbook",
    ) -> ToolResult:
        """Programmatic call (playbooks, MCP, REST). Logged into ``session`` like an LLM tool call."""
        call = ToolCall(id=f"pb_{uuid.uuid4().hex[:8]}", name=name, arguments=json.dumps(args or {}, default=str))
        if session is not None:
            session.append(
                "assistant_message",
                {"text": "", "tool_calls": [{"id": call.id, "name": name, "arguments": call.arguments}], "model": agent},
            )
        run = ToolRunContext(ctx=self.ctx, session_id=session.id if session else None, agent=agent, call_id=call.id)
        res = await self.execute(call, run)
        if session is not None:
            session.append(
                "tool_result",
                {
                    "tool_call_id": call.id,
                    "name": name,
                    "content": res.to_content(),
                    "is_error": res.is_error,
                    "artifacts": res.artifacts,
                },
            )
        return res
