"""Append-only session log. "Model-visible means logged": every LLM request is derivable from these events.

Event types
-----------
user_message      {text}
assistant_message {text, reasoning, tool_calls:[{id,name,arguments}], model, usage}
tool_result       {tool_call_id, name, content, is_error, artifacts}
compaction        {summary, upto_seq}
notice            {text, level}                 (harness notices shown to the model as system context)
verification      {total, verified, unverified}
approval          {request_id, tool, decision}
turn_start/turn_end, subagent {child_session, agent, task}
"""

from __future__ import annotations

import json
import threading
import time
import uuid
from collections.abc import Callable
from pathlib import Path
from typing import Any

from pydantic import BaseModel, Field


class SessionEvent(BaseModel):
    seq: int
    ts: float = Field(default_factory=time.time)
    session_id: str
    type: str
    data: dict[str, Any] = Field(default_factory=dict)


class SessionMeta(BaseModel):
    id: str
    created_at: float = Field(default_factory=time.time)
    agent: str = "orchestrator"
    title: str = ""
    parent_id: str | None = None
    meta: dict[str, Any] = Field(default_factory=dict)


class Session:
    def __init__(self, meta: SessionMeta, path: Path | None, on_event: Callable[[SessionEvent], None] | None = None):
        self.meta = meta
        self.path = path
        self.events: list[SessionEvent] = []
        self._lock = threading.Lock()
        self._on_event = on_event

    @property
    def id(self) -> str:
        return self.meta.id

    def append(self, type_: str, data: dict[str, Any] | None = None) -> SessionEvent:
        with self._lock:
            ev = SessionEvent(seq=len(self.events), session_id=self.id, type=type_, data=data or {})
            self.events.append(ev)
            if self.path is not None:
                with self.path.open("a") as f:
                    f.write(ev.model_dump_json() + "\n")
        if self._on_event:
            self._on_event(ev)
        return ev

    def of_type(self, *types: str) -> list[SessionEvent]:
        return [e for e in self.events if e.type in types]

    def last(self, type_: str) -> SessionEvent | None:
        for e in reversed(self.events):
            if e.type == type_:
                return e
        return None


class SessionStore:
    """File-backed persistence: ``<home>/sessions/<id>.meta.json`` + ``<id>.jsonl``."""

    def __init__(self, root: Path | None, on_event: Callable[[SessionEvent], None] | None = None):
        self.root = root
        if root is not None:
            root.mkdir(parents=True, exist_ok=True)
        self._open: dict[str, Session] = {}
        self._on_event = on_event

    def create(self, *, agent: str = "orchestrator", title: str = "", parent_id: str | None = None, **meta: Any) -> Session:
        sid = f"ses_{uuid.uuid4().hex[:12]}"
        m = SessionMeta(id=sid, agent=agent, title=title, parent_id=parent_id, meta=meta)
        path = None
        if self.root is not None:
            (self.root / f"{sid}.meta.json").write_text(m.model_dump_json(indent=2))
            path = self.root / f"{sid}.jsonl"
            path.touch()
        s = Session(m, path, self._on_event)
        self._open[sid] = s
        return s

    def open(self, sid: str) -> Session:
        if sid in self._open:
            return self._open[sid]
        if self.root is None or not (self.root / f"{sid}.meta.json").exists():
            raise KeyError(f"session {sid} not found")
        m = SessionMeta.model_validate_json((self.root / f"{sid}.meta.json").read_text())
        path = self.root / f"{sid}.jsonl"
        s = Session(m, path, self._on_event)
        if path.exists():
            for line in path.read_text().splitlines():
                if line.strip():
                    s.events.append(SessionEvent.model_validate(json.loads(line)))
        self._open[sid] = s
        return s

    def list(self) -> list[SessionMeta]:
        metas: dict[str, SessionMeta] = {s.id: s.meta for s in self._open.values()}
        if self.root is not None:
            for p in self.root.glob("*.meta.json"):
                sid = p.name.removesuffix(".meta.json")
                if sid not in metas:
                    try:
                        metas[sid] = SessionMeta.model_validate_json(p.read_text())
                    except Exception:  # noqa: BLE001
                        continue
        return sorted(metas.values(), key=lambda m: m.created_at, reverse=True)
