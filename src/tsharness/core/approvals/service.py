"""Approval policy and service.

Decision order for a tool call (``tools/pre-execute``):
1. per-tool override in the policy, else risk-based default (read/compute -> allow; write/external -> ask),
   tags listed in ``ask_tags`` escalate allow -> ask;
2. guards (listeners on ``tools/guard``) may return ``deny``/``cancel``/``ask`` (or ``{"decision", "reason"}``); a guard
   can deny or escalate but never allow; guard escalations are ``requires_human`` and never auto-approved;
3. ``ask`` is routed to the attached approval handler (CLI prompt, Web UI, REST). With no handler, the request
   waits as *pending* for ``resolve()`` (REST/Web) until ``timeout_s``; in ``auto_deny``/``auto_approve`` modes
   it is decided immediately (headless pipelines, MCP).
"""

from __future__ import annotations

import asyncio
import time
import uuid
from collections.abc import Awaitable, Callable
from enum import Enum
from typing import Any, Literal

from pydantic import BaseModel, Field

from tsharness.kernel.effects import Disposer


class Decision(str, Enum):
    ALLOW = "allow"
    DENY = "deny"
    ASK = "ask"
    CANCEL = "cancel"


class ApprovalPolicy(BaseModel):
    allow_risks: list[str] = Field(default_factory=lambda: ["read", "compute"])
    ask_risks: list[str] = Field(default_factory=lambda: ["write", "external"])
    deny_risks: list[str] = Field(default_factory=list)
    ask_tags: list[str] = Field(default_factory=lambda: ["destructive"])
    tool_overrides: dict[str, Decision] = Field(default_factory=dict)
    mode: Literal["interactive", "auto_approve", "auto_deny"] = "interactive"
    timeout_s: float = 600.0

    def decide(self, tool_name: str, risk: str, tags: frozenset[str] | set[str] = frozenset()) -> Decision:
        if tool_name in self.tool_overrides:
            return Decision(self.tool_overrides[tool_name])
        if risk in self.deny_risks:
            return Decision.DENY
        if risk in self.ask_risks:
            return Decision.ASK
        if risk in self.allow_risks:
            return Decision.ASK if set(tags) & set(self.ask_tags) else Decision.ALLOW
        return Decision.ASK


class ApprovalRequest(BaseModel):
    id: str = Field(default_factory=lambda: f"apr_{uuid.uuid4().hex[:10]}")
    created_at: float = Field(default_factory=time.time)
    session_id: str | None = None
    agent: str | None = None
    tool: str
    risk: str
    arguments: dict[str, Any] = Field(default_factory=dict)
    reason: str = ""
    requires_human: bool = Field(default=False, description="Escalated by a guardrail: never auto-approved")
    status: Literal["pending", "approved", "rejected", "expired"] = "pending"
    decided_by: str | None = None


Handler = Callable[[ApprovalRequest], Awaitable[bool] | bool]


class ApprovalService:
    def __init__(self, policy: ApprovalPolicy, events: Any | None = None) -> None:
        self.policy = policy
        self._events = events
        self._handler: Handler | None = None
        self._pending: dict[str, tuple[ApprovalRequest, asyncio.Future[bool]]] = {}
        self.history: list[ApprovalRequest] = []
        self._deciders: list[tuple[str, Callable[[ApprovalRequest], bool | None]]] = []

    def add_decider(self, name: str, fn: Callable[[ApprovalRequest], bool | None]) -> Disposer:
        """Delegated decisions (e.g. an agent's autonomy level). A decider returns True/False to decide or None to
        pass. Deciders never see ``requires_human`` requests (guardrail escalations)."""
        entry = (name, fn)
        self._deciders.append(entry)
        return Disposer(lambda: self._deciders.remove(entry) if entry in self._deciders else None, label=f"decider:{name}")

    def set_handler(self, handler: Handler) -> Disposer:
        prev = self._handler
        self._handler = handler

        def _off() -> None:
            self._handler = prev

        return Disposer(_off, label="approval-handler")

    def pending(self) -> list[ApprovalRequest]:
        return [r for r, _ in self._pending.values()]

    async def request(self, req: ApprovalRequest) -> bool:
        mode = self.policy.mode
        if not req.requires_human:
            for name, fn in list(self._deciders):
                verdict = fn(req)
                if verdict is not None:
                    return self._finish(req, bool(verdict), f"decider:{name}")
        if mode == "auto_approve" and not req.requires_human:
            return self._finish(req, True, "policy:auto_approve")
        if mode == "auto_deny" and self._handler is None:
            return self._finish(req, False, "policy:auto_deny")
        if self._events is not None:
            await self._events.emit("approval/requested", req)
        if self._handler is not None:
            res = self._handler(req)
            ok = await res if asyncio.iscoroutine(res) or isinstance(res, asyncio.Future) else bool(res)
            return self._finish(req, bool(ok), "handler")
        loop = asyncio.get_running_loop()
        fut: asyncio.Future[bool] = loop.create_future()
        self._pending[req.id] = (req, fut)
        try:
            ok = await asyncio.wait_for(fut, timeout=self.policy.timeout_s)
        except TimeoutError:
            req.status = "expired"
            self.history.append(req)
            return False
        finally:
            self._pending.pop(req.id, None)
        return self._finish(req, ok, req.decided_by or "api")

    def resolve(self, request_id: str, approved: bool, by: str = "api") -> bool:
        item = self._pending.get(request_id)
        if not item:
            return False
        req, fut = item
        req.decided_by = by
        if not fut.done():
            fut.get_loop().call_soon_threadsafe(fut.set_result, approved)
        return True

    def _finish(self, req: ApprovalRequest, ok: bool, by: str) -> bool:
        req.status = "approved" if ok else "rejected"
        req.decided_by = by
        self.history.append(req)
        if self._events is not None:
            self._events.emit_nowait("approval/decided", req)
        return ok
