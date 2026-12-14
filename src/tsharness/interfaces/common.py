"""Helpers shared by the CLI, REST API and MCP server."""

from __future__ import annotations

import json
import math
from datetime import date, datetime
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

from tsharness.kernel.harness import Harness


def load_harness(project: str | Path | None = None, profile: str | None = None, mode: str | None = None,
                 patches: list[dict[str, Any]] | None = None, home: str | Path | None = None) -> Harness:
    rows = list(patches or [])
    if mode:
        rows.append({"id": "core.tools", "config": {"policy": {"mode": mode}}})
    return Harness.load(project or Path.cwd(), profile=profile, patches=rows or None, home=home, strict=False)


def jsonable(obj: Any) -> Any:
    """Make tool summaries / frames safe for JSON (NaN → None, dates → ISO, numpy → python)."""
    if isinstance(obj, dict):
        return {str(k): jsonable(v) for k, v in obj.items()}
    if isinstance(obj, (list, tuple, set)):
        return [jsonable(v) for v in obj]
    if isinstance(obj, pd.DataFrame):
        return jsonable(obj.to_dict("records"))
    if isinstance(obj, (np.integer,)):
        return int(obj)
    if isinstance(obj, (np.floating, float)):
        f = float(obj)
        return None if math.isnan(f) or math.isinf(f) else f
    if isinstance(obj, (np.bool_,)):
        return bool(obj)
    if isinstance(obj, (pd.Timestamp, datetime, date)):
        return obj.isoformat()
    if obj is pd.NaT:
        return None
    if hasattr(obj, "model_dump"):
        return jsonable(obj.model_dump(mode="json"))
    return obj


def dumps(obj: Any, **kw: Any) -> str:
    return json.dumps(jsonable(obj), default=str, ensure_ascii=False, **kw)


def parse_kv(items: list[str] | None) -> dict[str, Any]:
    """key=value pairs; values parsed as JSON when possible (so h=12, ids='["a"]', flag=true work)."""
    out: dict[str, Any] = {}
    for it in items or []:
        if "=" not in it:
            raise ValueError(f"expected key=value, got {it!r}")
        k, v = it.split("=", 1)
        try:
            out[k.strip()] = json.loads(v)
        except json.JSONDecodeError:
            out[k.strip()] = v
    return out


def plugin_table(h: Harness) -> list[dict[str, Any]]:
    rows = []
    for r in h.rows:
        lp = h.loader.loaded.get(r.id)
        p = lp.plugin if lp else None
        rows.append({"id": r.id, "bundle": r.bundle, "status": "loaded" if lp else ("disabled" if r.disabled else f"failed: {h.loader.failed.get(r.id, '?')}"),
                     "provides": list(getattr(p, "provides", ()) or ()), "description": getattr(p, "description", "") if p else ""})
    return rows
