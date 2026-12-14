"""Agent profiles in plain language, with *deterministic* guardrails and progressive autonomy.

A profile states the agent's Intent, Objectives, Tasks, Decisions it may take and Rules it must follow (IOTDR),
which become its system prompt. Rules that match known patterns are also compiled into guardrails enforced in
code at the tool pipeline (``tools/guard``) — the model cannot talk its way past them. Rules that do not compile
stay prompt-only and are reported as *not enforced*, so nobody mistakes a sentence for a control.

Autonomy levels (what happens to actions the policy would otherwise send to a person):
- supervised: every action (risk write/external, or tagged ``decision``) needs a person.
- assisted:   internal actions within guardrails run on their own; external ones (to partners/systems) need a person.
- autonomous: all actions within guardrails run on their own.
Guardrail hits always go to a person (``ask``) or are blocked (``deny``) at every level.
"""

from __future__ import annotations

import fnmatch
import json
import re
import time
from collections import defaultdict
from pathlib import Path
from typing import Any, Literal

from pydantic import BaseModel, Field

from tsharness.network.rules import matches

Autonomy = Literal["supervised", "assisted", "autonomous"]
AUTONOMY_DESCRIPTIONS = {
    "supervised": "Every action needs a person's approval; the agent prepares and recommends.",
    "assisted": "Internal actions within guardrails run automatically; anything sent outside needs approval.",
    "autonomous": "All actions within guardrails run automatically; guardrail hits still go to a person.",
}
ACTION_TAGS = {"decision", "external_write", "publish", "queue"}


class Guardrail(BaseModel):
    tool: str = Field(default="*", description="Tool name or glob")
    when: dict[str, Any] = Field(default_factory=dict, description="Conditions on tool args + facts (rule syntax)")
    effect: Literal["deny", "ask"] = "ask"
    reason: str
    source_rule: str | None = None


class AgentProfile(BaseModel):
    name: str
    description: str = ""
    intent: str
    objectives: list[str] = Field(default_factory=list)
    tasks: list[str] = Field(default_factory=list)
    decisions: list[str] = Field(default_factory=list)
    rules: list[str] = Field(default_factory=list)
    guardrails: list[Guardrail] = Field(default_factory=list)
    autonomy: Autonomy = "supervised"
    tools: list[str] = Field(default_factory=lambda: ["*"])
    exclude_tools: list[str] = Field(default_factory=list)
    model: str | None = Field(default=None, description="LLM ref or 'task:<class>' for the model router")
    escalate_to: str = "user:planner"
    max_steps: int = 20
    created_at: float = Field(default_factory=time.time)

    def system_prompt(self) -> str:
        def bullets(xs: list[str]) -> str:
            return "\n".join(f"- {x}" for x in xs) or "- (none)"

        enforced = [g.source_rule for g in self.guardrails if g.source_rule]
        return (f"# Agent profile: {self.name}\n\n## Intent\n{self.intent}\n\n## Objectives\n{bullets(self.objectives)}\n\n"
                f"## Tasks\n{bullets(self.tasks)}\n\n## Decisions you may take\n{bullets(self.decisions)}\n\n"
                f"## Rules you must follow\n{bullets(self.rules)}\n\n"
                f"## Autonomy: {self.autonomy}\n{AUTONOMY_DESCRIPTIONS[self.autonomy]} Rules enforced in code: "
                f"{len(enforced)} of {len(self.rules)}. If an action is blocked or needs approval, do not retry it: "
                f"explain what is needed and who must decide ({self.escalate_to}).")


# ---- natural-language rule → guardrail ------------------------------------------------------------------------------
_VERB_TOOLS = {
    "approv": "approve_purchase_orders", "order": "approve_purchase_orders", "buy": "approve_purchase_orders",
    "purchas": "approve_purchase_orders", "issu": "approve_purchase_orders", "send": "send_documents",
    "pay": "release_invoices", "releas": "release_invoices", "publish": "lake_publish_gold", "write": "write_back",
}
_AMT = r"\$?\s*([\d][\d,]*(?:\.\d+)?)\s*(k|m|thousand|million)?"
_NEG = r"(?:never|do not|don't|must not|cannot|can't|not allowed to|no)"


def _amount(num: str, unit: str | None) -> float:
    v = float(num.replace(",", ""))
    return v * {"k": 1e3, "thousand": 1e3, "m": 1e6, "million": 1e6}.get((unit or "").lower(), 1)


def _verb_tool(text: str) -> str | None:
    """The tool governed by the first action verb in the sentence."""
    hits = [(m.start(), tool) for stem, tool in _VERB_TOOLS.items() if (m := re.search(rf"\b{stem}\w*", text))]
    return min(hits)[1] if hits else None


def compile_rule(rule: str) -> Guardrail | None:
    """Compile common rule shapes into a guardrail; None means prompt-only."""
    t = rule.lower().strip()
    m = re.search(rf"(?:above|over|more than|exceed\w*|greater than|>)\s*{_AMT}", t)
    if m:
        amount = _amount(m.group(1), m.group(2))
        tool = _verb_tool(t[: m.start()]) or _verb_tool(t)
        if tool:
            without_ok = re.search(r"\bwithout (?:a |an |the )?(?:approval|manager|sign[- ]off|human|review|person)", t)
            asks = re.search(r"\b(approval|approve[sd]? by|sign[- ]off|escalat\w*|human|manager|ask|review)\b", t) and not re.match(rf"^{_NEG}\b", t)
            effect = "ask" if (without_ok or asks or not re.search(rf"\b{_NEG}\b", t)) else "deny"
            return Guardrail(tool=tool, when={"value": {"gt": amount}}, effect=effect,  # type: ignore[arg-type]
                             reason=f"value above {amount:,.0f} ({rule})", source_rule=rule)
    if re.search(r"only .*\b(contract|preferred|approved|registered)\w* (supplier|vendor|partner)", t):
        return Guardrail(tool="approve_purchase_orders", when={"non_contract_lines": {"gt": 0}}, effect="deny",
                         reason=f"order includes items without a supplier contract ({rule})", source_rule=rule)
    if re.search(r"(error|failed|validation)", t) and re.search(rf"\b{_NEG}\b", t) and _verb_tool(t) == "approve_purchase_orders":
        return Guardrail(tool="approve_purchase_orders", when={"validation_errors": {"gt": 0}}, effect="deny",
                         reason=f"PO has validation errors ({rule})", source_rule=rule)
    if re.search(r"\b(hold|mismatch\w*|unmatched|not matched|fail\w* (?:3-way |three-way )?match\w*|discrepanc\w*)\b", t) and _verb_tool(t) == "release_invoices":
        return Guardrail(tool="release_invoices", when={"held": {"gt": 0}}, effect="deny" if re.search(rf"\b{_NEG}\b", t) else "ask",
                         reason=f"invoice failed 3-way match ({rule})", source_rule=rule)
    m2 = re.search(r"(?:supplier|partner|vendor)\s+([a-z0-9_\-]+)", t)
    if m2 and re.search(rf"\b{_NEG}\b", t) and (tool := _verb_tool(t)):
        return Guardrail(tool=tool, when={"partners": {"contains": m2.group(1).upper()}}, effect="deny",
                         reason=f"partner {m2.group(1).upper()} is excluded ({rule})", source_rule=rule)
    if re.search(rf"\b{_NEG}\b.*\b(delete|drop|remove)\b", t):
        return Guardrail(tool="*drop*", effect="deny", reason=f"destructive action ({rule})", source_rule=rule)
    if re.search(r"(ask|approval|escalate|check with).*(before|prior to).*(send|contact)", t) or re.search(rf"\b{_NEG}\b.*\bsend\b", t):
        return Guardrail(tool="send_documents", effect="ask" if "ask" in t or "approval" in t or "check" in t or "escalat" in t else "deny",
                         reason=f"sending to partners ({rule})", source_rule=rule)
    if re.search(rf"\b{_NEG}\b.*\b(publish|write back|write-back)\b", t):
        return Guardrail(tool="lake_publish_gold" if "publish" in t else "write_back", effect="deny", reason=rule, source_rule=rule)
    return None


def compile_profile(p: AgentProfile) -> tuple[AgentProfile, list[dict[str, Any]]]:
    """Add compiled guardrails for rules not already compiled. Returns (profile, per-rule compile report)."""
    have = {g.source_rule for g in p.guardrails}
    report = []
    for r in p.rules:
        if r in have:
            report.append({"rule": r, "enforced": True, "guardrail": next(g.model_dump() for g in p.guardrails if g.source_rule == r)})
            continue
        g = compile_rule(r)
        if g:
            p.guardrails.append(g)
        report.append({"rule": r, "enforced": g is not None, "guardrail": g.model_dump() if g else None,
                       "note": None if g else "prompt-only: not enforced in code (add a structured guardrail to enforce)"})
    return p, report


def evaluate(p: AgentProfile, tool_name: str, risk: str, tags: frozenset[str] | set[str], facts: dict[str, Any]) -> dict[str, Any] | None:
    """The guard decision for a tool call made by this profile's agent (None = no objection)."""
    allowed = any(fnmatch.fnmatch(tool_name, pat) for pat in p.tools) and not any(fnmatch.fnmatch(tool_name, pat) for pat in p.exclude_tools)
    if not allowed:
        return {"decision": "deny", "reason": f"tool '{tool_name}' is outside profile '{p.name}'", "by": f"profile:{p.name}"}
    for g in p.guardrails:
        if fnmatch.fnmatch(tool_name, g.tool) and matches(g.when, facts):
            return {"decision": g.effect, "reason": g.reason, "by": f"guardrail:{p.name}", "guardrail": g.model_dump()}
    is_action = risk in ("write", "external") or bool(set(tags) & ACTION_TAGS)
    if p.autonomy == "supervised" and is_action:
        return {"decision": "ask", "reason": f"profile '{p.name}' is supervised: actions need approval", "by": f"autonomy:{p.name}"}
    return None


def autonomy_allows(p: AgentProfile, risk: str, tags: frozenset[str] | set[str]) -> bool | None:
    """Delegated approval for policy-level 'ask' (guardrails already passed). None = a person decides."""
    if p.autonomy == "autonomous":
        return True
    if p.autonomy == "assisted":
        external = risk == "external" or "external_write" in tags
        return None if external else True
    return None


# ---- trust ledger / progressive autonomy ----------------------------------------------------------------------------
class TrustLedger:
    """Per-profile counters from approvals and tool results; recommends promotion/demotion of autonomy."""

    def __init__(self, path: Path | None = None) -> None:
        self.path = path
        self.c: dict[str, dict[str, int]] = defaultdict(lambda: defaultdict(int))
        if path and path.exists():
            for k, v in json.loads(path.read_text()).items():
                self.c[k].update(v)

    def bump(self, agent: str, key: str, n: int = 1) -> None:
        self.c[agent][key] += n
        if self.path:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            self.path.write_text(json.dumps({k: dict(v) for k, v in self.c.items()}, indent=1))

    def report(self, p: AgentProfile, min_reviews: int = 20) -> dict[str, Any]:
        c = self.c.get(p.name, {})
        approved, rejected = c.get("human_approved", 0), c.get("human_rejected", 0)
        reviews = approved + rejected
        rate = approved / reviews if reviews else None
        rec, why = p.autonomy, "not enough reviewed decisions yet"
        if reviews >= min_reviews and rate is not None:
            if rate >= 0.95 and c.get("guardrail_blocked", 0) == 0 and p.autonomy != "autonomous":
                rec = "assisted" if p.autonomy == "supervised" else "autonomous"
                why = f"{approved}/{reviews} recommendations approved by people ({rate:.0%}) and no guardrail violations"
            elif rate < 0.8 and p.autonomy != "supervised":
                rec = "supervised" if p.autonomy == "assisted" else "assisted"
                why = f"people rejected {rejected}/{reviews} ({1 - rate:.0%}) — reduce autonomy"
            else:
                why = f"approval rate {rate:.0%} over {reviews} reviews — keep current level"
        return {"agent": p.name, "autonomy": p.autonomy, "tool_calls": c.get("tool_calls", 0), "tool_errors": c.get("tool_errors", 0),
                "auto_executed": c.get("auto_executed", 0), "human_approved": approved, "human_rejected": rejected,
                "guardrail_blocked": c.get("guardrail_blocked", 0), "guardrail_escalated": c.get("guardrail_escalated", 0),
                "approval_rate": round(rate, 3) if rate is not None else None, "recommended_autonomy": rec, "why": why}
