"""Data-quality primitives: Issue, CheckContext, check registry and the scorecard."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any, Literal

import numpy as np
import pandas as pd
from pydantic import BaseModel, Field

from tsharness.data.schema import DatasetSpec, season_length
from tsharness.kernel.effects import Disposer

Severity = Literal["info", "warning", "error", "critical"]
SEVERITY_PENALTY = {"info": 0, "warning": 3, "error": 10, "critical": 25}


class Issue(BaseModel):
    code: str
    family: str
    severity: Severity
    message: str
    n_rows: int = 0
    n_series: int = 0
    affected_series: list[str] = Field(default_factory=list)
    evidence: dict[str, Any] = Field(default_factory=dict)
    fix: dict[str, Any] | None = None  # {"action": ..., "params": {...}, "auto": bool}


class DQThresholds(BaseModel):
    outlier_z: float = 6.0
    outlier_window: int = 9
    flatline_periods: int = 8
    min_history: int = 13
    discontinued_after_periods: int = 4
    late_series_periods: int = 4
    freshness_sla_periods: int = 2
    psi_warn: float = 0.25
    drift_window: int = 13
    restatement_rel_tol: float = 0.01
    stockout_zero_run: int = 2


@dataclass
class CheckContext:
    spec: DatasetSpec
    thresholds: DQThresholds = field(default_factory=DQThresholds)
    master: pd.DataFrame | None = None  # item/location master (optional)
    previous: pd.DataFrame | None = None  # previous snapshot, canonical (optional)
    contract: dict[str, Any] | None = None
    as_of: pd.Timestamp | None = None

    @property
    def freq(self) -> str | None:
        return self.spec.freq

    @property
    def season(self) -> int:
        return season_length(self.spec.freq)

    def col(self, role: str, df: pd.DataFrame) -> str | None:
        c = self.spec.role(role)
        return c if c and c in df.columns else None


CheckFn = Callable[[pd.DataFrame, CheckContext], list[Issue]]


@dataclass
class CheckDef:
    code: str
    family: str
    description: str
    fn: CheckFn


DEFAULT_CHECKS: list[CheckDef] = []


def check(code: str, family: str, description: str) -> Callable[[CheckFn], CheckFn]:
    def deco(fn: CheckFn) -> CheckFn:
        DEFAULT_CHECKS.append(CheckDef(code, family, description, fn))
        return fn

    return deco


class CheckRegistry:
    """``ctx.dq``: plugins add/remove checks; ``run`` executes all (or selected families)."""

    def __init__(self) -> None:
        self._checks: dict[str, CheckDef] = {}

    def add(self, c: CheckDef) -> Disposer:
        self._checks[c.code] = c

        def _off() -> None:
            if self._checks.get(c.code) is c:
                del self._checks[c.code]

        return Disposer(_off, label=f"check:{c.code}")

    def list(self) -> list[CheckDef]:
        return sorted(self._checks.values(), key=lambda c: (c.family, c.code))

    def run(self, df: pd.DataFrame, cctx: CheckContext, families: list[str] | None = None) -> list[Issue]:
        issues: list[Issue] = []
        for c in self.list():
            if families and c.family not in families:
                continue
            try:
                issues.extend(c.fn(df, cctx))
            except Exception as e:  # noqa: BLE001 - one broken check must not hide the others
                issues.append(Issue(code=f"{c.code}.check_failed", family=c.family, severity="info",
                                    message=f"check {c.code} could not run: {type(e).__name__}: {e}"))
        order = {"critical": 0, "error": 1, "warning": 2, "info": 3}
        return sorted(issues, key=lambda i: (order[i.severity], i.family, i.code))


def series_list(ids: pd.Series | list[str] | np.ndarray, limit: int = 50) -> tuple[list[str], int]:
    u = list(dict.fromkeys(map(str, list(ids))))
    return u[:limit], len(u)


def scorecard(issues: list[Issue]) -> dict[str, Any]:
    penalty = sum(SEVERITY_PENALTY[i.severity] for i in issues)
    score = max(0, 100 - penalty)
    by_sev = {s: sum(1 for i in issues if i.severity == s) for s in SEVERITY_PENALTY}
    by_family: dict[str, int] = {}
    for i in issues:
        by_family[i.family] = by_family.get(i.family, 0) + 1
    status = "fail" if by_sev["critical"] or by_sev["error"] else ("warn" if by_sev["warning"] else "pass")
    return {"score": score, "status": status, "by_severity": by_sev, "by_family": by_family, "issues": len(issues)}


def issues_frame(issues: list[Issue]) -> pd.DataFrame:
    return pd.DataFrame([
        {
            "code": i.code, "family": i.family, "severity": i.severity, "message": i.message, "n_rows": i.n_rows,
            "n_series": i.n_series, "affected_series": ", ".join(i.affected_series[:20]),
            "fix_action": (i.fix or {}).get("action"), "auto_fix": bool((i.fix or {}).get("auto")),
        }
        for i in issues
    ], columns=["code", "family", "severity", "message", "n_rows", "n_series", "affected_series", "fix_action", "auto_fix"])
