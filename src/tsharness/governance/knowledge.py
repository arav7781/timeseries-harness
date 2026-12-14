"""Knowledge base of reasoning artifacts — policies, SOPs, decision criteria, contracts — that agents search and
cite. Documents are chunked by heading/paragraph and indexed with TF-IDF (word + character n-grams, no network);
when an embeddings endpoint is configured the score blends TF-IDF with embedding cosine similarity."""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Callable
from pathlib import Path
from typing import Any

import numpy as np
from pydantic import BaseModel, Field

from tsharness.core.skills.loader import parse_frontmatter


class KnowledgeDoc(BaseModel):
    id: str = ""
    title: str
    kind: str = Field(default="policy", description="policy / sop / decision_criteria / contract / note")
    text: str
    tags: list[str] = Field(default_factory=list)
    source: str | None = None

    def model_post_init(self, __context: Any) -> None:
        if not self.id:
            self.id = "kb_" + hashlib.sha1((self.title + self.text[:200]).encode()).hexdigest()[:10]


def chunk(doc: KnowledgeDoc, max_chars: int = 900) -> list[dict[str, Any]]:
    parts: list[tuple[str, str]] = []
    heading = doc.title
    buf: list[str] = []
    for line in doc.text.splitlines():
        if line.startswith("#"):
            if buf:
                parts.append((heading, "\n".join(buf).strip()))
                buf = []
            heading = line.lstrip("#").strip()
        else:
            buf.append(line)
    if buf:
        parts.append((heading, "\n".join(buf).strip()))
    out = []
    for h, body in parts:
        if not body:
            continue
        paras = re.split(r"\n\s*\n", body)
        cur = ""
        for para in paras:
            if len(cur) + len(para) > max_chars and cur:
                out.append({"doc_id": doc.id, "title": doc.title, "kind": doc.kind, "section": h, "text": cur.strip()})
                cur = ""
            cur += para + "\n\n"
        if cur.strip():
            out.append({"doc_id": doc.id, "title": doc.title, "kind": doc.kind, "section": h, "text": cur.strip()})
    return out


class KnowledgeBase:
    def __init__(self, path: Path | None = None, embed: Callable[[list[str]], list[list[float]]] | None = None) -> None:
        self.path = path
        self.embed = embed
        self.docs: dict[str, KnowledgeDoc] = {}
        self._chunks: list[dict[str, Any]] = []
        self._vec: Any = None
        self._mat: Any = None
        self._emb: np.ndarray | None = None
        if path and path.exists():
            for d in json.loads(path.read_text()):
                k = KnowledgeDoc.model_validate(d)
                self.docs[k.id] = k
        self._dirty = True

    def add(self, doc: KnowledgeDoc, persist: bool = True) -> KnowledgeDoc:
        self.docs[doc.id] = doc
        self._dirty = True
        if persist and self.path:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            self.path.write_text(json.dumps([d.model_dump() for d in self.docs.values() if d.source != "builtin"], indent=1))
        return doc

    def load_dir(self, d: Path, source: str = "builtin") -> int:
        n = 0
        for f in sorted(d.glob("*.md")):
            meta, body = parse_frontmatter(f.read_text())
            self.add(KnowledgeDoc(title=meta.get("title", f.stem.replace("-", " ").title()), kind=meta.get("kind", "policy"),
                                  text=body, tags=meta.get("tags", []), source=source), persist=False)
            n += 1
        return n

    def _build(self) -> None:
        from sklearn.feature_extraction.text import TfidfVectorizer
        from sklearn.pipeline import FeatureUnion

        self._chunks = [c for d in self.docs.values() for c in chunk(d)]
        texts = [f"{c['title']} {c['section']} {c['text']}" for c in self._chunks]
        if not texts:
            self._mat = None
            self._dirty = False
            return
        self._vec = FeatureUnion([("w", TfidfVectorizer(ngram_range=(1, 2), sublinear_tf=True, stop_words="english")),
                                  ("c", TfidfVectorizer(analyzer="char_wb", ngram_range=(3, 5), sublinear_tf=True))])
        self._mat = self._vec.fit_transform(texts)
        self._emb = None
        if self.embed:
            try:
                e = np.asarray(self.embed(texts), dtype=float)
                self._emb = e / np.maximum(np.linalg.norm(e, axis=1, keepdims=True), 1e-12)
            except Exception:  # noqa: BLE001 - fall back to TF-IDF only
                self._emb = None
        self._dirty = False

    def search(self, query: str, k: int = 5, kind: str | None = None) -> list[dict[str, Any]]:
        if self._dirty:
            self._build()
        if self._mat is None:
            return []
        q = self._vec.transform([query])
        tf = (self._mat @ q.T).toarray().ravel()
        tf = tf / (np.linalg.norm(q.toarray()) * np.sqrt(np.asarray(self._mat.multiply(self._mat).sum(axis=1)).ravel()) + 1e-12)
        score = tf
        if self._emb is not None and self.embed:
            try:
                qe = np.asarray(self.embed([query])[0], dtype=float)
                qe = qe / max(np.linalg.norm(qe), 1e-12)
                score = 0.4 * tf + 0.6 * (self._emb @ qe)
            except Exception:  # noqa: BLE001
                pass
        order = np.argsort(-score)
        out = []
        for i in order:
            c = self._chunks[i]
            if kind and c["kind"] != kind:
                continue
            if score[i] <= 0.02:
                break
            out.append({**c, "score": round(float(score[i]), 4), "cite": f"[{c['title']} › {c['section']}]"})
            if len(out) >= k:
                break
        return out
