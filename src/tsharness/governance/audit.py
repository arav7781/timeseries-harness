"""Tamper-evident audit trail: an append-only JSONL hash chain.

Each record stores ``prev_hash`` and ``hash = sha256(canonical_json(record without hash))``. Editing, deleting or
re-ordering any past record breaks every later hash, which :meth:`AuditLog.verify` detects and locates. Large
payloads are stored as a digest (so the log proves *what* was used without copying data). Approvals can carry an
electronic-signature style meaning ("approved", "reviewed") and reason.

This supports GxP / 21 CFR Part 11-style audit-trail expectations (who, what, when, why, unalterable history); the
harness itself is not a validated system — validation is the deploying organisation's responsibility.
"""

from __future__ import annotations

import hashlib
import json
import threading
import time
from pathlib import Path
from typing import Any

GENESIS = "0" * 64


def _canon(obj: Any) -> str:
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), default=str, ensure_ascii=False)


def digest(obj: Any) -> str:
    return hashlib.sha256(_canon(obj).encode()).hexdigest()


def _compact(details: dict[str, Any], limit: int = 2000) -> dict[str, Any]:
    out = {}
    for k, v in details.items():
        s = _canon(v)
        out[k] = v if len(s) <= limit else {"sha256": hashlib.sha256(s.encode()).hexdigest(), "chars": len(s)}
    return out


class AuditLog:
    def __init__(self, path: Path | None = None) -> None:
        self.path = path
        self._lock = threading.Lock()
        self._records: list[dict[str, Any]] = []
        if path and path.exists():
            self._records = [json.loads(line) for line in path.read_text().splitlines() if line.strip()]

    @property
    def head(self) -> str:
        return self._records[-1]["hash"] if self._records else GENESIS

    def append(self, actor: str, action: str, target: str | None = None, details: dict[str, Any] | None = None, *,
               signature: dict[str, Any] | None = None) -> dict[str, Any]:
        with self._lock:
            rec = {"seq": len(self._records) + 1, "ts": round(time.time(), 6), "actor": actor, "action": action, "target": target,
                   "details": _compact(details or {}), "prev_hash": self.head}
            if signature:
                rec["signature"] = signature
            rec["hash"] = digest(rec)
            self._records.append(rec)
            if self.path:
                self.path.parent.mkdir(parents=True, exist_ok=True)
                with self.path.open("a") as fh:
                    fh.write(_canon(rec) + "\n")
            return rec

    def verify(self) -> dict[str, Any]:
        """Re-read from disk (if persisted) and walk the chain."""
        recs = [json.loads(line) for line in self.path.read_text().splitlines() if line.strip()] if self.path and self.path.exists() else self._records
        prev = GENESIS
        for i, r in enumerate(recs):
            body = {k: v for k, v in r.items() if k != "hash"}
            if r.get("prev_hash") != prev:
                return {"ok": False, "records": len(recs), "broken_at_seq": r.get("seq", i + 1), "reason": "prev_hash does not match previous record"}
            if digest(body) != r.get("hash"):
                return {"ok": False, "records": len(recs), "broken_at_seq": r.get("seq", i + 1), "reason": "record content was modified"}
            if r.get("seq") != i + 1:
                return {"ok": False, "records": len(recs), "broken_at_seq": r.get("seq"), "reason": "sequence gap (record removed or re-ordered)"}
            prev = r["hash"]
        return {"ok": True, "records": len(recs), "head": prev}

    def query(self, actor: str | None = None, action: str | None = None, target: str | None = None, since: float | None = None,
              limit: int = 100) -> list[dict[str, Any]]:
        out = [r for r in self._records if (actor is None or r["actor"] == actor or r["actor"].startswith(actor))
               and (action is None or r["action"].startswith(action)) and (target is None or r.get("target") == target)
               and (since is None or r["ts"] >= since)]
        return out[-limit:] if limit > 0 else []  # [-0:] would be every record

    def stats(self) -> dict[str, Any]:
        by_actor: dict[str, int] = {}
        by_action: dict[str, int] = {}
        for r in self._records:
            by_actor[r["actor"]] = by_actor.get(r["actor"], 0) + 1
            by_action[r["action"]] = by_action.get(r["action"], 0) + 1
        return {"records": len(self._records), "head": self.head, "by_actor": by_actor, "by_action": by_action}
