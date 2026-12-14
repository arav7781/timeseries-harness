"""Event → action rules ("when an ASN arrives late, open a case and ask the inventory planner to re-plan").

A rule listens to a harness event (``object/created``, ``case/opened``, ``exception/raised``, ``playbook/end`` ...),
checks conditions on the event payload with a small safe evaluator (no ``eval``), and runs actions *through the
normal tool pipeline* — so approvals, guardrails and the audit log apply to automated actions exactly as to agents.
Loops are prevented by a cascade-depth limit and per-(rule, object) de-duplication.
"""

from __future__ import annotations

import contextvars
import json
import re
import time
import uuid
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import Any

from pydantic import BaseModel, Field

_depth: contextvars.ContextVar[int] = contextvars.ContextVar("rule_depth", default=0)
OPS = ("eq", "ne", "gt", "gte", "lt", "lte", "in", "nin", "contains", "exists", "regex")


class Action(BaseModel):
    tool: str | None = Field(default=None, description="Run a tool with args")
    playbook: str | None = Field(default=None, description="Run a playbook with params")
    agent: str | None = Field(default=None, description="Give a task to an agent (or agent profile)")
    case: dict[str, Any] | None = Field(default=None, description="Open a case: {title, type, priority, assignee, partner_visible}")
    args: dict[str, Any] = Field(default_factory=dict)
    task: str | None = None


class Rule(BaseModel):
    id: str = Field(default_factory=lambda: "rule_" + uuid.uuid4().hex[:6])
    name: str
    description: str = ""
    event: str = Field(description="Event name, e.g. object/created")
    when: dict[str, Any] = Field(default_factory=dict, description="{'path': value} or {'path': {'op': value}}; all must hold")
    then: list[Action]
    enabled: bool = True
    once_per: str | None = Field(default=None, description="Payload path used to fire at most once per object (e.g. doc_id)")


def get_path(obj: Any, path: str) -> Any:
    cur = obj
    for part in path.split("."):
        if isinstance(cur, dict):
            cur = cur.get(part)
        elif isinstance(cur, list) and part.isdigit():
            cur = cur[int(part)] if int(part) < len(cur) else None
        else:
            cur = getattr(cur, part, None)
        if cur is None:
            return None
    return cur


def _cmp(v: Any, op: str, target: Any) -> bool:
    try:
        if op == "eq":
            return v == target
        if op == "ne":
            return v != target
        if op == "gt":
            return v is not None and float(v) > float(target)
        if op == "gte":
            return v is not None and float(v) >= float(target)
        if op == "lt":
            return v is not None and float(v) < float(target)
        if op == "lte":
            return v is not None and float(v) <= float(target)
        if op == "in":
            return v in target
        if op == "nin":
            return v not in target
        if op == "contains":
            return target in (v or [])
        if op == "exists":
            return (v is not None) == bool(target)
        if op == "regex":
            return v is not None and re.search(str(target), str(v)) is not None
    except (TypeError, ValueError):
        return False
    raise ValueError(f"unknown operator {op!r} (use one of {OPS})")


def matches(when: dict[str, Any], payload: Any) -> bool:
    for path, cond in when.items():
        v = get_path(payload, path)
        if isinstance(cond, dict) and cond and all(k in OPS for k in cond):
            if not all(_cmp(v, op, t) for op, t in cond.items()):
                return False
        elif v != cond:
            return False
    return True


_TPL = re.compile(r"\{\{\s*([\w.]+)\s*\}\}")


def render(value: Any, payload: Any) -> Any:
    """Replace {{path}} in strings (whole-string templates keep the value's type)."""
    if isinstance(value, str):
        m = _TPL.fullmatch(value.strip())
        if m:
            return get_path(payload, m.group(1))
        return _TPL.sub(lambda mm: str(get_path(payload, mm.group(1))), value)
    if isinstance(value, dict):
        return {k: render(v, payload) for k, v in value.items()}
    if isinstance(value, list):
        return [render(v, payload) for v in value]
    return value


Executor = Callable[[Rule, Action, dict[str, Any]], Awaitable[dict[str, Any]]]


class RulesEngine:
    def __init__(self, path: Path | None = None, executor: Executor | None = None, max_depth: int = 3) -> None:
        self.path = path
        self.executor = executor
        self.max_depth = max_depth
        self._rules: dict[str, Rule] = {}
        self._fired: set[tuple[str, str]] = set()
        self.log: list[dict[str, Any]] = []
        if path and path.exists():
            for d in json.loads(path.read_text()):
                r = Rule.model_validate(d)
                self._rules[r.id] = r

    def _save(self) -> None:
        if self.path:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            self.path.write_text(json.dumps([r.model_dump() for r in self._rules.values()], indent=1))

    def add(self, r: Rule) -> Rule:
        self._rules[r.id] = r
        self._save()
        return r

    def remove(self, rid: str) -> bool:
        ok = self._rules.pop(rid, None) is not None
        self._save()
        return ok

    def list(self) -> list[Rule]:
        return list(self._rules.values())

    def events(self) -> set[str]:
        return {r.event for r in self._rules.values() if r.enabled}

    async def handle(self, event: str, payload: dict[str, Any]) -> list[dict[str, Any]]:
        depth = _depth.get()
        if depth >= self.max_depth:
            return []
        results = []
        for r in list(self._rules.values()):
            if not r.enabled or r.event != event or not matches(r.when, payload):
                continue
            if r.once_per:
                key = (r.id, str(get_path(payload, r.once_per)))
                if key in self._fired:
                    continue
                self._fired.add(key)
            tok = _depth.set(depth + 1)
            try:
                for a in r.then:
                    act = Action.model_validate(render(a.model_dump(), {"event": event, **payload, "payload": payload}))
                    t0 = time.time()
                    try:
                        res = await self.executor(r, act, payload) if self.executor else {"status": "no_executor"}
                        status = "error" if res.get("is_error") else "ok"
                    except Exception as e:  # noqa: BLE001 - a failing action must not break the event bus
                        res, status = {"error": str(e)}, "error"
                    entry = {"ts": t0, "rule": r.id, "rule_name": r.name, "event": event, "action": act.model_dump(exclude_none=True),
                             "status": status, "seconds": round(time.time() - t0, 3), "result": _brief(res)}
                    self.log.append(entry)
                    results.append(entry)
            finally:
                _depth.reset(tok)
        return results


def _brief(res: dict[str, Any]) -> dict[str, Any]:
    out = {}
    for k, v in list(res.items())[:12]:
        out[k] = v if isinstance(v, (str, int, float, bool, type(None))) else (v if len(str(v)) < 300 else str(v)[:300])
    return out


DEFAULT_RULES: list[dict[str, Any]] = [
    {"name": "Invoice arrives → 3-way match", "event": "object/created", "when": {"object": "document", "type": "invoice"},
     "once_per": "doc_id", "then": [{"tool": "match_invoices", "args": {"doc_ids": ["{{doc_id}}"], "open_cases": True}}]},
    {"name": "Goods receipt arrives → re-match that PO's invoices", "event": "object/created", "when": {"object": "document", "type": "receipt"},
     "once_per": "doc_id", "then": [{"tool": "match_invoices", "args": {"ref_pos": ["{{ref_po}}"], "open_cases": True}}]},
    {"name": "EPCIS events arrive → verify serialization", "event": "object/created", "when": {"object": "epcis"},
     "then": [{"tool": "verify_serialization", "args": {"open_cases": True}}]},
    {"name": "Suspect product → P1 case for quality", "event": "case/opened", "when": {"type": "suspect_product"},
     "once_per": "case_id", "then": [{"tool": "update_case", "args": {"case_id": "{{case_id}}", "assignee": "user:quality",
                                                                      "comment": "Auto-assigned to Quality per suspect-product SOP."}}]},
]
