"""Work management: cases with SLAs, assignees (people *or* agents), a threaded conversation that can be shared
with the trading partner (multi-enterprise collaboration), linked objects, and a full transition history."""

from __future__ import annotations

import json
import threading
import time
import uuid
from collections.abc import Callable
from pathlib import Path
from typing import Any, Literal

from pydantic import BaseModel, Field

CaseStatus = Literal["open", "in_progress", "waiting_partner", "resolved", "closed", "cancelled"]
TRANSITIONS: dict[str, set[str]] = {
    "open": {"in_progress", "waiting_partner", "resolved", "cancelled"},
    "in_progress": {"waiting_partner", "resolved", "open", "cancelled"},
    "waiting_partner": {"in_progress", "resolved", "open"},
    "resolved": {"closed", "in_progress"},
    "closed": set(),
    "cancelled": set(),
}
SLA_HOURS = {"P1": 4, "P2": 24, "P3": 72, "P4": 168}
CASE_TYPES = {
    "po_review": "A PO failed validation or is above the auto-approval limit.",
    "invoice_hold": "An invoice failed 3-way match and payment is on hold.",
    "late_ack": "A supplier has not acknowledged a PO within the agreed time.",
    "shortage": "Received less than ordered / shipped.",
    "disruption": "A supply disruption needs a mitigation decision.",
    "suspect_product": "Serialized product failed verification and is quarantined (DSCSA-style investigation).",
    "data_quality": "A data problem blocks planning.",
    "forecast_exception": "Forecast bias/accuracy or demand anomaly needs a planner decision.",
    "inventory_risk": "Stockout or overstock risk needs action.",
    "partner_onboarding": "A new trading partner is being connected.",
    "general": "Anything else.",
}


class Comment(BaseModel):
    ts: float = Field(default_factory=time.time)
    author: str
    text: str
    visibility: Literal["internal", "partner"] = "internal"


class Case(BaseModel):
    id: str = Field(default_factory=lambda: "case_" + uuid.uuid4().hex[:8])
    type: str = "general"
    title: str
    description: str = ""
    status: CaseStatus = "open"
    priority: Literal["P1", "P2", "P3", "P4"] = "P3"
    created_at: float = Field(default_factory=time.time)
    due_at: float = 0.0
    assignee: str | None = Field(default=None, description="'user:alice' or 'agent:inventory-planner'")
    partner: str | None = None
    partner_visible: bool = False
    links: list[str] = Field(default_factory=list, description="Document ids, artifact handles, exception ids")
    dedupe_key: str | None = None
    thread: list[Comment] = Field(default_factory=list)
    history: list[dict[str, Any]] = Field(default_factory=list)
    resolution: str | None = None
    data: dict[str, Any] = Field(default_factory=dict)

    def model_post_init(self, __context: Any) -> None:
        if not self.due_at:
            self.due_at = self.created_at + SLA_HOURS[self.priority] * 3600

    def sla(self, now: float | None = None) -> str:
        now = now or time.time()
        if self.status in ("resolved", "closed", "cancelled"):
            return "met" if (self.history and self.history[-1]["ts"] <= self.due_at) else "missed"
        if now > self.due_at:
            return "breached"
        total = self.due_at - self.created_at
        return "at_risk" if total and (self.due_at - now) / total < 0.25 else "on_track"


class WorkQueue:
    def __init__(self, path: Path | None = None, on_event: Callable[[str, dict[str, Any]], None] | None = None) -> None:
        self.path = path
        self.on_event = on_event
        self._c: dict[str, Case] = {}
        self._lock = threading.Lock()
        if path and path.exists():
            for d in json.loads(path.read_text()):
                c = Case.model_validate(d)
                self._c[c.id] = c

    def _save(self) -> None:
        if self.path:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            self.path.write_text(json.dumps([c.model_dump(mode="json") for c in self._c.values()], indent=1, default=str))

    def _emit(self, ev: str, c: Case, **extra: Any) -> None:
        if self.on_event:
            self.on_event(ev, {"case_id": c.id, "type": c.type, "status": c.status, "priority": c.priority, "assignee": c.assignee,
                               "partner": c.partner, "title": c.title, **extra})

    def open(self, *, title: str, type: str = "general", actor: str = "system", **kw: Any) -> tuple[Case, bool]:
        key = kw.get("dedupe_key")
        with self._lock:
            if key:
                for c in self._c.values():
                    if c.dedupe_key == key and c.status not in ("closed", "cancelled", "resolved"):
                        return c, False
            c = Case(title=title, type=type, **kw)
            c.history.append({"ts": time.time(), "actor": actor, "action": "opened", "to": "open"})
            self._c[c.id] = c
            self._save()
        self._emit("case/opened", c)
        return c, True

    def get(self, cid: str) -> Case:
        if cid not in self._c:
            raise KeyError(f"case {cid} not found")
        return self._c[cid]

    def transition(self, cid: str, status: str, actor: str, note: str | None = None, resolution: str | None = None) -> Case:
        with self._lock:
            c = self.get(cid)
            if status != c.status and status not in TRANSITIONS[c.status]:
                raise ValueError(f"cannot move case from {c.status} to {status} (allowed: {sorted(TRANSITIONS[c.status])})")
            c.history.append({"ts": time.time(), "actor": actor, "action": "status", "from": c.status, "to": status, "note": note})
            c.status = status  # type: ignore[assignment]
            if resolution:
                c.resolution = resolution
            if note:
                c.thread.append(Comment(author=actor, text=note))
            self._save()
        self._emit("case/updated", c, change="status")
        return c

    def assign(self, cid: str, assignee: str, actor: str) -> Case:
        with self._lock:
            c = self.get(cid)
            c.history.append({"ts": time.time(), "actor": actor, "action": "assign", "from": c.assignee, "to": assignee})
            c.assignee = assignee
            if c.status == "open":
                c.status = "in_progress"
            self._save()
        self._emit("case/updated", c, change="assignee")
        return c

    def comment(self, cid: str, author: str, text: str, visibility: str = "internal") -> Case:
        with self._lock:
            c = self.get(cid)
            if visibility == "partner" and not c.partner_visible:
                c.partner_visible = True
            c.thread.append(Comment(author=author, text=text, visibility=visibility))  # type: ignore[arg-type]
            if author.startswith("partner:") and c.status == "waiting_partner":
                c.history.append({"ts": time.time(), "actor": author, "action": "status", "from": c.status, "to": "in_progress"})
                c.status = "in_progress"
            self._save()
        self._emit("case/updated", c, change="comment", author=author)
        return c

    def list(self, status: str | None = "active", type: str | None = None, assignee: str | None = None, partner: str | None = None) -> list[Case]:
        out = []
        for c in self._c.values():
            if status == "active" and c.status in ("resolved", "closed", "cancelled"):
                continue
            if status not in (None, "active", "all") and c.status != status:
                continue
            if type and c.type != type:
                continue
            if assignee and c.assignee != assignee:
                continue
            if partner and c.partner != partner:
                continue
            out.append(c)
        return sorted(out, key=lambda c: (c.priority, c.due_at))

    def partner_view(self, partner: str) -> list[dict[str, Any]]:
        """What a trading partner sees: only shared cases and only partner-visible messages."""
        out = []
        for c in self._c.values():
            if c.partner != partner or not c.partner_visible:
                continue
            out.append({"id": c.id, "type": c.type, "title": c.title, "status": c.status, "priority": c.priority, "due_at": c.due_at,
                        "messages": [m.model_dump() for m in c.thread if m.visibility == "partner"]})
        return out

    def stats(self) -> dict[str, Any]:
        act = self.list("active")
        sla: dict[str, int] = {}
        for c in act:
            sla[c.sla()] = sla.get(c.sla(), 0) + 1
        by_type: dict[str, int] = {}
        for c in act:
            by_type[c.type] = by_type.get(c.type, 0) + 1
        return {"active": len(act), "total": len(self._c), "sla": sla, "by_type": by_type,
                "by_priority": {p: sum(1 for c in act if c.priority == p) for p in SLA_HOURS},
                "assigned_to_agents": sum(1 for c in act if (c.assignee or "").startswith("agent:"))}

    def brief(self, c: Case) -> dict[str, Any]:
        return {"id": c.id, "type": c.type, "title": c.title, "status": c.status, "priority": c.priority, "sla": c.sla(),
                "assignee": c.assignee, "partner": c.partner, "partner_visible": c.partner_visible, "links": c.links[:10],
                "messages": len(c.thread), "due_in_hours": round((c.due_at - time.time()) / 3600, 1)}
