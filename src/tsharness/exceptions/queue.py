"""Persisted exception queue: the planner's work list.

Every exception has a kind, severity, the series it concerns, a human message, the evidence (artifact handle) and a
suggested action. Raising the same (kind, unique_id) while one is still open updates it instead of duplicating.
Lifecycle: open → acknowledged → resolved (each transition is recorded with who/when/note).
"""

from __future__ import annotations

import json
import threading
import time
import uuid
from pathlib import Path
from typing import Any, Literal

from pydantic import BaseModel, Field

from tsharness.kernel.errors import HarnessError

Severity = Literal["info", "low", "medium", "high", "critical"]
SEV_RANK = {"info": 0, "low": 1, "medium": 2, "high": 3, "critical": 4}

KIND_DESCRIPTIONS = {
    "stockout_risk": "projected on-hand runs out before a new order can arrive",
    "reorder_now": "inventory position is at or below the reorder point",
    "overstock": "stock covers far more periods than needed (cash tied up, obsolescence risk)",
    "forecast_bias": "tracking signal outside ±4: the forecast is systematically high or low",
    "accuracy_breach": "forecast error (WAPE) above the agreed limit",
    "demand_anomaly": "unusual spike, dip, level shift or trend break in recent demand",
    "data_quality": "a data issue that blocks or degrades planning",
    "interval_miscalibrated": "prediction intervals cover far fewer actuals than they should",
}


class ExceptionItem(BaseModel):
    id: str
    created_at: float
    updated_at: float
    kind: str
    severity: Severity = "medium"
    unique_id: str | None = None
    title: str
    message: str = ""
    evidence: list[str] = Field(default_factory=list)
    metrics: dict[str, Any] = Field(default_factory=dict)
    suggested_action: str = ""
    owner: str | None = None
    status: Literal["open", "acknowledged", "resolved"] = "open"
    occurrences: int = 1
    history: list[dict[str, Any]] = Field(default_factory=list)
    session_id: str | None = None


class ExceptionQueue:
    def __init__(self, path: Path, on_raise: Any = None):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._on_raise = on_raise
        self._items: dict[str, ExceptionItem] = {}
        if self.path.exists():
            for row in json.loads(self.path.read_text() or "[]"):
                it = ExceptionItem(**row)
                self._items[it.id] = it

    def _save(self) -> None:
        tmp = self.path.with_suffix(".tmp")
        tmp.write_text(json.dumps([i.model_dump() for i in self._items.values()], default=str, indent=1))
        tmp.replace(self.path)

    def raise_(self, kind: str, title: str, *, severity: Severity = "medium", unique_id: str | None = None, message: str = "",
               evidence: list[str] | None = None, metrics: dict[str, Any] | None = None, suggested_action: str = "",
               owner: str | None = None, session_id: str | None = None) -> tuple[ExceptionItem, bool]:
        now = time.time()
        with self._lock:
            for it in self._items.values():
                if it.status != "resolved" and it.kind == kind and it.unique_id == unique_id:
                    it.updated_at, it.occurrences = now, it.occurrences + 1
                    it.title, it.message = title, message or it.message
                    it.metrics = metrics or it.metrics
                    it.evidence = list(dict.fromkeys([*it.evidence, *(evidence or [])]))
                    if SEV_RANK[severity] > SEV_RANK[it.severity]:
                        it.severity = severity
                    self._save()
                    return it, False
            it = ExceptionItem(id="exc_" + uuid.uuid4().hex[:8], created_at=now, updated_at=now, kind=kind, severity=severity,
                               unique_id=unique_id, title=title, message=message, evidence=evidence or [], metrics=metrics or {},
                               suggested_action=suggested_action, owner=owner, session_id=session_id,
                               history=[{"ts": now, "event": "raised"}])
            self._items[it.id] = it
            self._save()
        if self._on_raise:
            self._on_raise(it)
        return it, True

    def get(self, exc_id: str) -> ExceptionItem:
        if exc_id not in self._items:
            raise HarnessError(f"unknown exception {exc_id}", code="NOT_FOUND")
        return self._items[exc_id]

    def list(self, status: str | None = "open", severity_min: str | None = None, kind: str | None = None,
             unique_id: str | None = None, limit: int = 500) -> list[ExceptionItem]:
        items = [i for i in self._items.values()
                 if (status in (None, "all") or i.status == status or (status == "active" and i.status != "resolved"))
                 and (kind is None or i.kind == kind) and (unique_id is None or i.unique_id == unique_id)
                 and (severity_min is None or SEV_RANK[i.severity] >= SEV_RANK[severity_min])]
        items.sort(key=lambda i: (-SEV_RANK[i.severity], -i.updated_at))
        return items[:limit]

    def _transition(self, exc_id: str, status: str, by: str, note: str) -> ExceptionItem:
        with self._lock:
            it = self.get(exc_id)
            it.status = status  # type: ignore[assignment]
            it.updated_at = time.time()
            it.history.append({"ts": it.updated_at, "event": status, "by": by, "note": note})
            self._save()
            return it

    def ack(self, exc_id: str, by: str = "user", note: str = "") -> ExceptionItem:
        return self._transition(exc_id, "acknowledged", by, note)

    def resolve(self, exc_id: str, by: str = "user", note: str = "") -> ExceptionItem:
        return self._transition(exc_id, "resolved", by, note)

    def assign(self, exc_id: str, owner: str) -> ExceptionItem:
        with self._lock:
            it = self.get(exc_id)
            it.owner = owner
            it.history.append({"ts": time.time(), "event": "assigned", "owner": owner})
            self._save()
            return it

    def stats(self) -> dict[str, Any]:
        out: dict[str, Any] = {"total": len(self._items), "by_status": {}, "open_by_severity": {}, "open_by_kind": {}}
        for i in self._items.values():
            out["by_status"][i.status] = out["by_status"].get(i.status, 0) + 1
            if i.status != "resolved":
                out["open_by_severity"][i.severity] = out["open_by_severity"].get(i.severity, 0) + 1
                out["open_by_kind"][i.kind] = out["open_by_kind"].get(i.kind, 0) + 1
        return out
