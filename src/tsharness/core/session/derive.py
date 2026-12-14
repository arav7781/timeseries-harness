"""Project model-visible history from the session log."""

from __future__ import annotations

from tsharness.core.session.log import Session, SessionEvent
from tsharness.llm.base import Message, ToolCall


def derive_messages(session: Session, system_prompt: str, *, echo_reasoning: bool = False) -> list[Message]:
    events: list[SessionEvent] = session.events
    msgs: list[Message] = [Message(role="system", content=system_prompt)]
    start = 0
    comp = session.last("compaction")
    if comp is not None:
        start = int(comp.data["upto_seq"]) + 1
        msgs.append(
            Message(
                role="user",
                content="[Summary of earlier work in this session — artifact handles remain valid]\n"
                + comp.data["summary"],
            )
        )
    pending_notices: list[str] = []
    for ev in events[start:]:
        t = ev.type
        if t == "user_message":
            text = ev.data.get("text", "")
            if pending_notices:
                text = "\n".join(pending_notices) + "\n\n" + text
                pending_notices.clear()
            msgs.append(Message(role="user", content=text))
        elif t == "assistant_message":
            if pending_notices:  # a notice (verifier, step budget) belongs before the reply it caused, not in the next question
                msgs.append(Message(role="user", content="\n".join(pending_notices)))
                pending_notices.clear()
            calls = [ToolCall(id=c["id"], name=c["name"], arguments=c["arguments"]) for c in ev.data.get("tool_calls", [])]
            msgs.append(
                Message(
                    role="assistant",
                    content=ev.data.get("text") or None,
                    tool_calls=calls or None,
                    reasoning=ev.data.get("reasoning") if echo_reasoning else None,
                    provider_state=ev.data.get("provider_state"),
                )
            )
        elif t == "tool_result":
            msgs.append(
                Message(role="tool", tool_call_id=ev.data["tool_call_id"], name=ev.data.get("name"), content=ev.data["content"])
            )
        elif t == "notice":
            pending_notices.append(f"[harness notice] {ev.data.get('text', '')}")
    if pending_notices:
        msgs.append(Message(role="user", content="\n".join(pending_notices)))
    return msgs


def estimate_tokens(messages: list[Message]) -> int:
    """Cheap estimate (~4 chars/token) used for compaction thresholds."""
    n = 0
    for m in messages:
        n += len(m.content or "") + len(m.reasoning or "")
        for c in m.tool_calls or []:
            n += len(c.arguments) + len(c.name)
    return n // 4 + 4 * len(messages)
