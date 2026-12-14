"""Compaction: replace older events with a logged summary when the context grows too large.

The summary is deterministic (no LLM call): the user requests, the tools that ran with their key outputs, and
every artifact handle produced — handles stay valid, so nothing is lost; the agent can re-open any artifact.
The cut point is always the start of an assistant step, so tool calls are never separated from their results.
"""

from __future__ import annotations

import json

from tsharness.core.session.log import Session


def _short(content: str, n: int = 400) -> str:
    try:
        obj = json.loads(content)
        if isinstance(obj, dict):
            keep = {k: v for k, v in obj.items() if not isinstance(v, (list, dict)) or k in ("artifacts", "headline")}
            content = json.dumps(keep, default=str)
    except (json.JSONDecodeError, TypeError):
        pass
    return content if len(content) <= n else content[:n] + "…"


def choose_cut(session: Session, keep_last_steps: int = 2) -> int | None:
    """Return the seq to compact up to (inclusive), or None if there is nothing worth compacting."""
    comp = session.last("compaction")
    start = int(comp.data["upto_seq"]) + 1 if comp else 0
    step_starts = [e.seq for e in session.events[start:] if e.type in ("assistant_message", "user_message")]
    if len(step_starts) <= keep_last_steps:
        return None
    cut_at = step_starts[-keep_last_steps]
    return cut_at - 1 if cut_at - 1 >= start else None


def compact(session: Session, keep_last_steps: int = 2) -> bool:
    upto = choose_cut(session, keep_last_steps)
    if upto is None:
        return False
    prev = session.last("compaction")
    start = int(prev.data["upto_seq"]) + 1 if prev else 0
    lines: list[str] = []
    if prev:
        lines.append(prev.data["summary"])
    artifacts: list[str] = []
    for ev in session.events[start : upto + 1]:
        if ev.type == "user_message":
            lines.append(f"USER: {ev.data.get('text', '')[:600]}")
        elif ev.type == "assistant_message":
            if ev.data.get("text"):
                lines.append(f"ASSISTANT: {ev.data['text'][:600]}")
            for c in ev.data.get("tool_calls", []):
                lines.append(f"CALL {c['name']}({c['arguments'][:300]})")
        elif ev.type == "tool_result":
            artifacts.extend(ev.data.get("artifacts", []))
            status = "ERROR" if ev.data.get("is_error") else "OK"
            lines.append(f"RESULT {ev.data.get('name')} [{status}]: {_short(ev.data.get('content', ''))}")
    if artifacts:
        lines.append("ARTIFACTS PRODUCED: " + ", ".join(dict.fromkeys(artifacts)))
    session.append("compaction", {"summary": "\n".join(lines)[-20000:], "upto_seq": upto})
    return True
