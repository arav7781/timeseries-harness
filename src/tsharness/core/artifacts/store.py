"""Artifact store: content-addressed Parquet/JSON/HTML artifacts referenced by short handles.

The LLM never sees raw tables: tools exchange handles (``ds_…``, ``fc_…``) and compact summaries. Every artifact
carries lineage (parents, params) so any number can be traced to the code that produced it. Handles are derived
from content, so re-running a pipeline on identical input yields identical handles (idempotent reruns).
"""

from __future__ import annotations

import hashlib
import io
import json
import threading
import time
from pathlib import Path
from typing import Any

import pandas as pd
from pydantic import BaseModel, Field

from tsharness.kernel.errors import ArtifactNotFound

PREFIX = {
    "dataset": "ds",
    "job_code": "code",
    "layout": "lay",
    "forecast": "fc",
    "backtest": "bt",
    "leaderboard": "lb",
    "issues": "dq",
    "inventory": "inv",
    "exceptions": "ex",
    "scenario": "sc",
    "report": "rp",
    "classification": "cl",
    "hierarchy": "hy",
    "anomalies": "an",
    "simulation": "sim",
    "json": "js",
    "figure": "fg",
    "table": "tb",
}


class ArtifactMeta(BaseModel):
    id: str
    kind: str
    format: str  # parquet | json | html | md | bytes
    path: str
    created_at: float = Field(default_factory=time.time)
    description: str = ""
    parents: list[str] = Field(default_factory=list)
    params: dict[str, Any] = Field(default_factory=dict)
    rows: int | None = None
    columns: list[str] | None = None
    content_hash: str = ""
    session_id: str | None = None

    def brief(self) -> dict[str, Any]:
        d = {"handle": self.id, "kind": self.kind, "description": self.description}
        if self.rows is not None:
            d["rows"] = self.rows
        if self.columns is not None:
            d["columns"] = self.columns[:25]
        return d


def _jsonable(obj: Any) -> Any:
    return json.loads(json.dumps(obj, default=str))


def frame_hash(df: pd.DataFrame) -> str:
    h = hashlib.sha256()
    h.update("|".join(map(str, df.columns)).encode())
    h.update("|".join(map(str, df.dtypes)).encode())
    try:
        h.update(pd.util.hash_pandas_object(df, index=False).values.tobytes())
    except TypeError:  # unhashable cells (lists/dicts)
        h.update(df.to_json(orient="split", date_format="iso", default_handler=str).encode())
    return h.hexdigest()


class ArtifactStore:
    def __init__(self, root: Path):
        self.root = Path(root)
        self.root.mkdir(parents=True, exist_ok=True)
        self._lock = threading.Lock()
        self._index: dict[str, ArtifactMeta] = {}
        self._listeners: list[Any] = []
        for p in self.root.glob("*.meta.json"):
            try:
                m = ArtifactMeta.model_validate_json(p.read_text())
                self._index[m.id] = m
            except Exception:  # noqa: BLE001
                continue

    def on_created(self, fn: Any) -> None:
        self._listeners.append(fn)

    # -- write --------------------------------------------------------------------------------------
    def _register(self, meta: ArtifactMeta) -> ArtifactMeta:
        with self._lock:
            existing = self._index.get(meta.id)
            if existing is not None:
                return existing
            (self.root / f"{meta.id}.meta.json").write_text(meta.model_dump_json(indent=2))
            self._index[meta.id] = meta
        for fn in self._listeners:
            try:
                fn(meta)
            except Exception:  # noqa: BLE001
                pass
        return meta

    def _handle(self, kind: str, digest: str, params: dict[str, Any] | None) -> str:
        prefix = PREFIX.get(kind, kind[:3])
        h = hashlib.sha256((digest + kind + json.dumps(_jsonable(params or {}), sort_keys=True)).encode()).hexdigest()
        return f"{prefix}_{h[:10]}"

    def put_frame(
        self,
        df: pd.DataFrame,
        kind: str = "dataset",
        *,
        parents: list[str] | tuple[str, ...] = (),
        params: dict[str, Any] | None = None,
        description: str = "",
        session_id: str | None = None,
    ) -> ArtifactMeta:
        df = df.reset_index(drop=True)
        digest = frame_hash(df)
        hid = self._handle(kind, digest, params)
        if hid in self._index:
            return self._index[hid]
        path = self.root / f"{hid}.parquet"
        out = df.copy()
        for c in out.columns:  # parquet needs string column names and consistent object types
            if out[c].dtype == object:
                sample = out[c].dropna()
                if len(sample) and not all(isinstance(v, str) for v in sample.head(200)):
                    out[c] = out[c].map(lambda v: v if v is None or isinstance(v, str) else json.dumps(v, default=str))
        out.columns = [str(c) for c in out.columns]
        out.to_parquet(path, index=False)
        meta = ArtifactMeta(
            id=hid,
            kind=kind,
            format="parquet",
            path=str(path),
            description=description,
            parents=list(parents),
            params=_jsonable(params or {}),
            rows=len(df),
            columns=[str(c) for c in df.columns],
            content_hash=digest,
            session_id=session_id,
        )
        return self._register(meta)

    def put_json(
        self,
        obj: Any,
        kind: str = "json",
        *,
        parents: list[str] | tuple[str, ...] = (),
        params: dict[str, Any] | None = None,
        description: str = "",
        session_id: str | None = None,
    ) -> ArtifactMeta:
        text = json.dumps(_jsonable(obj), indent=2, sort_keys=True)
        digest = hashlib.sha256(text.encode()).hexdigest()
        hid = self._handle(kind, digest, params)
        if hid in self._index:
            return self._index[hid]
        path = self.root / f"{hid}.json"
        path.write_text(text)
        meta = ArtifactMeta(
            id=hid, kind=kind, format="json", path=str(path), description=description, parents=list(parents),
            params=_jsonable(params or {}), content_hash=digest, session_id=session_id,
        )
        return self._register(meta)

    def put_text(
        self,
        text: str,
        kind: str = "report",
        *,
        ext: str = "html",
        parents: list[str] | tuple[str, ...] = (),
        params: dict[str, Any] | None = None,
        description: str = "",
        session_id: str | None = None,
    ) -> ArtifactMeta:
        digest = hashlib.sha256(text.encode()).hexdigest()
        hid = self._handle(kind, digest, params)
        if hid in self._index:
            return self._index[hid]
        path = self.root / f"{hid}.{ext}"
        path.write_text(text)
        meta = ArtifactMeta(
            id=hid, kind=kind, format=ext, path=str(path), description=description, parents=list(parents),
            params=_jsonable(params or {}), content_hash=digest, session_id=session_id,
        )
        return self._register(meta)

    # -- read ---------------------------------------------------------------------------------------
    def meta(self, handle: str) -> ArtifactMeta:
        try:
            return self._index[handle]
        except KeyError:
            raise ArtifactNotFound(f"artifact '{handle}' not found") from None

    def exists(self, handle: str) -> bool:
        return handle in self._index

    def get_frame(self, handle: str) -> pd.DataFrame:
        m = self.meta(handle)
        if m.format != "parquet":
            raise ArtifactNotFound(f"artifact '{handle}' is {m.format}, not a table")
        return pd.read_parquet(m.path)

    def get_json(self, handle: str) -> Any:
        m = self.meta(handle)
        if m.format != "json":
            raise ArtifactNotFound(f"artifact '{handle}' is {m.format}, not json")
        return json.loads(Path(m.path).read_text())

    def get_text(self, handle: str) -> str:
        return Path(self.meta(handle).path).read_text()

    def get_bytes(self, handle: str) -> bytes:
        return Path(self.meta(handle).path).read_bytes()

    def list(self, kind: str | None = None, session_id: str | None = None) -> list[ArtifactMeta]:
        items = [m for m in self._index.values() if (kind is None or m.kind == kind)]
        if session_id:
            items = [m for m in items if m.session_id == session_id]
        return sorted(items, key=lambda m: m.created_at, reverse=True)

    def lineage(self, handle: str, depth: int = 20) -> dict[str, Any]:
        m = self.meta(handle)
        node: dict[str, Any] = {"handle": m.id, "kind": m.kind, "description": m.description, "params": m.params}
        if depth > 0 and m.parents:
            node["parents"] = [self.lineage(p, depth - 1) for p in m.parents if p in self._index]
        return node

    def find_param(self, handle: str, key: str) -> Any:
        """Walk lineage (breadth-first) for the nearest ``params[key]`` (e.g. the dataset spec)."""
        queue, seen = [handle], set()
        while queue:
            h = queue.pop(0)
            if h in seen or h not in self._index:
                continue
            seen.add(h)
            m = self._index[h]
            if key in m.params:
                return m.params[key]
            queue.extend(m.parents)
        return None

    def preview(self, handle: str, n: int = 10) -> dict[str, Any]:
        m = self.meta(handle)
        if m.format == "parquet":
            df = self.get_frame(handle)
            head = df.head(n)
            buf = io.StringIO()
            head.to_csv(buf, index=False)
            return {**m.brief(), "preview_csv": buf.getvalue()}
        if m.format == "json":
            text = json.dumps(self.get_json(handle), default=str)
            return {**m.brief(), "preview_json": text[:4000]}
        return {**m.brief(), "path": m.path}
