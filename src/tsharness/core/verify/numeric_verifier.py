"""Numeric verifier: every number in a final answer must be traceable to tool output (or the user's message).

Guards against the classic failure of LLM forecasting assistants: fluent narratives with invented figures.
A claimed number is *verified* if some number in the evidence corpus matches it within display precision
(``12.3%`` matches 0.1234 or 12.31; ``11.0k`` matches 11,024). Trivial numbers (small counts, years, dates)
are ignored, and so is the fixed scale a score is read against (the ``100`` in ``97/100`` or ``97 out of 100``).
"""

from __future__ import annotations

import json
import math
import re
from dataclasses import dataclass, field
from typing import Any

_DATE = re.compile(r"\b\d{4}-\d{2}-\d{2}(?:[T ]\d{2}:\d{2}(?::\d{2})?)?\b")
# written dates ("May 30", "30 June", "Jun 12, 2016"): the day is not a claimed quantity. Month names are matched
# capitalised only, so "may" the verb does not hide a number.
_MONTH = r"(?:Jan(?:uary)?|Feb(?:ruary)?|Mar(?:ch)?|Apr(?:il)?|May|June?|July?|Aug(?:ust)?|Sep(?:t(?:ember)?)?|Oct(?:ober)?|Nov(?:ember)?|Dec(?:ember)?)\.?"
_WDATE = re.compile(rf"\b{_MONTH}\s+\d{{1,2}}(?:st|nd|rd|th)?\b|\b\d{{1,2}}(?:st|nd|rd|th)?\s+{_MONTH}(?![a-z])")
_HANDLE = re.compile(r"\b[a-z]{2,3}_[0-9a-f]{6,}\b")
# a score or rating written against a fixed scale ("DQ 97/100", "4.5/5", "8 out of 10"): the scale is a unit, not a
# claimed quantity, so only the numerator is checked. Other denominators ("136/139 items") are real counts and stay
# claims, and a denominator that continues into a date or number ("3/10/2016", "5/100.5", "1/100k") is left alone.
_SCALE_DENOMINATOR = re.compile(
    r"(?<![\w.,/])(?P<num>\d{1,3}(?:,\d{3})+(?:\.\d+)?|\d+(?:\.\d+)?)(?:\s*/\s*|\s+out\s+of\s+)(?:5|10|100|1000)(?![\w/]|[.,]\d|\s?%)"
)
_NUM = re.compile(
    r"(?<![\w.])(?P<sign>[-+−])?(?P<num>\d{1,3}(?:,\d{3})+(?:\.\d+)?|\d+(?:\.\d+)?)(?P<suffix>\s?(?:%|[kKMB]\b|pp\b))?"
)
_SCALE = {"k": 1e3, "K": 1e3, "M": 1e6, "B": 1e9}


@dataclass
class Claim:
    text: str
    value: float
    decimals: int
    percent: bool
    scale: float


@dataclass
class VerificationReport:
    total: int = 0
    verified: int = 0
    unverified: list[str] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return not self.unverified

    def to_dict(self) -> dict[str, Any]:
        return {"total": self.total, "verified": self.verified, "unverified": self.unverified, "ok": self.ok}


def extract_claims(text: str) -> list[Claim]:
    text = _DATE.sub(" ", text)
    text = _WDATE.sub(" ", text)
    text = _HANDLE.sub(" ", text)
    text = _SCALE_DENOMINATOR.sub(lambda m: m.group("num"), text)
    out: list[Claim] = []
    for m in _NUM.finditer(text):
        raw = m.group("num")
        val = float(raw.replace(",", ""))
        if m.group("sign") in ("-", "−"):
            val = -val
        suffix = (m.group("suffix") or "").strip()
        decimals = len(raw.split(".")[1]) if "." in raw else 0
        scale = _SCALE.get(suffix, 1.0)
        out.append(
            Claim(text=m.group(0).strip(), value=val, decimals=decimals, percent=suffix in ("%", "pp"), scale=scale)
        )
    return out


def _numbers_from_json(obj: Any, acc: list[float]) -> None:
    if isinstance(obj, bool) or obj is None:
        return
    if isinstance(obj, (int, float)):
        if math.isfinite(obj):
            acc.append(float(obj))
    elif isinstance(obj, str):
        for c in extract_claims(obj):
            acc.append(c.value * c.scale)
    elif isinstance(obj, dict):
        for v in obj.values():
            _numbers_from_json(v, acc)
    elif isinstance(obj, list):
        for v in obj:
            _numbers_from_json(v, acc)


def build_corpus(texts: list[str]) -> list[float]:
    acc: list[float] = []
    for t in texts:
        try:
            _numbers_from_json(json.loads(t), acc)
        except (json.JSONDecodeError, TypeError):
            for c in extract_claims(t):
                acc.append(c.value * c.scale)
    return acc


def _is_trivial(c: Claim, ignore_below: float) -> bool:
    v = abs(c.value * c.scale)
    if c.decimals == 0 and not c.percent and c.scale == 1.0:
        if v <= ignore_below:
            return True
        if 1900 <= v <= 2100:  # years
            return True
    return False


def verify_text(text: str, evidence: list[str], *, ignore_below: float = 12, rel_tol: float = 0.005) -> VerificationReport:
    corpus = build_corpus(evidence)
    rep = VerificationReport()
    if not corpus:
        corpus = []
    import numpy as np

    arr = np.array(corpus, dtype=float) if corpus else np.array([], dtype=float)
    for c in extract_claims(text):
        if _is_trivial(c, ignore_below):
            continue
        rep.total += 1
        candidates = [c.value * c.scale]
        if c.percent:
            candidates.append(c.value / 100.0)  # 12.3% <-> 0.123
        unit = 0.5 * (10 ** -c.decimals) * c.scale
        found = False
        for cand in candidates:
            if arr.size == 0:
                break
            tol_abs = unit if cand == c.value * c.scale else unit / 100.0
            diff = np.abs(arr - cand)
            tol = np.maximum(tol_abs + 1e-9, rel_tol * np.abs(arr))
            if np.any(diff <= tol) or np.any(np.abs(np.abs(arr) - abs(cand)) <= tol):
                found = True
                break
        if found:
            rep.verified += 1
        else:
            rep.unverified.append(c.text)
    return rep
