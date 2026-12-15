"""Playbooks: deterministic, LLM-free DAGs of the *same* tools the agents use.

They run through the tool pipeline (validation, approvals, guards, lineage), emit ``playbook/step`` events for live
UIs, and record each step in the session as ``playbook_step`` events (not chat messages, so an agent can call a
playbook as a tool without corrupting its conversation). ``tsh run weekly-forecast`` needs no LLM at all.
"""

from __future__ import annotations

import json
import time
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from pydantic import BaseModel

from tsharness.kernel.effects import Disposer
from tsharness.kernel.errors import HarnessError


class StepFailed(HarnessError):
    code = "PLAYBOOK_STEP_FAILED"


@dataclass
class PlaybookRun:
    ctx: Any
    playbook: str
    session: Any | None = None
    run_id: str = field(default_factory=lambda: "pb_" + uuid.uuid4().hex[:8])
    steps: list[dict[str, Any]] = field(default_factory=list)
    agent: str = "playbook"

    async def call(self, tool: str, why: str = "", optional: bool = False, **args: Any) -> dict[str, Any]:
        """Invoke a tool through the full pipeline and record the step."""
        args = {k: v for k, v in args.items() if v is not None}
        t0 = time.time()
        step = {"n": len(self.steps) + 1, "tool": tool, "why": why, "args": args, "status": "running"}
        if optional and tool not in {t.name for t in self.ctx.tools.all()}:
            # an optional step whose plugin is not loaded is skipped, not failed: no error, no incident
            step.update(status="skipped", seconds=0.0, artifacts=[], summary={"skipped": f"tool '{tool}' is not loaded in this profile"})
            self.steps.append(step)
            self.ctx.events.emit_nowait("playbook/step", {"run_id": self.run_id, "playbook": self.playbook, **step})
            return {}
        self.ctx.events.emit_nowait("playbook/step", {"run_id": self.run_id, "playbook": self.playbook, **step})
        res = await self.ctx.tools.invoke(tool, args, session=None, agent=self.agent)
        step.update(status="error" if res.is_error else "ok", seconds=round(time.time() - t0, 2),
                     artifacts=res.artifacts, summary=_brief(res.summary))
        self.steps.append(step)
        self.ctx.events.emit_nowait("playbook/step", {"run_id": self.run_id, "playbook": self.playbook, **step})
        if self.session is not None:
            self.session.append("playbook_step", {"run_id": self.run_id, "playbook": self.playbook, **step})
        if res.is_error and not optional:
            raise StepFailed(f"step {step['n']} {tool} failed: {res.summary.get('message') or res.summary}")
        return res.summary


def _brief(summary: dict[str, Any], limit: int = 40) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for k, v in list(summary.items())[:limit]:
        if isinstance(v, (str, int, float, bool)) or v is None or isinstance(v, dict) and len(str(v)) < 600 or isinstance(v, list) and len(str(v)) < 400:
            out[k] = v
    return out


PlaybookFn = Callable[[PlaybookRun, BaseModel], Awaitable[dict[str, Any]]]


@dataclass
class Playbook:
    name: str
    description: str
    Params: type[BaseModel]
    fn: PlaybookFn
    steps_outline: list[str] = field(default_factory=list)


PLAN_PLAYBOOKS = ("weekly_forecast", "medallion_refresh")
KEY_HANDLES = ("clean_dataset_handle", "forecast_handle", "reconciled_handle", "policy_handle", "leaderboard_handle", "backtest_handle",
               "master_handle", "positions_handle", "anomalies_handle", "monitor_handle", "issues_after_handle", "report_handle")


class PlaybookService:
    """Registry + runner. Also owns the *latest planning run* (persisted in ``<home>/last_run.json``), which the web UI,
    the CLI and agents use as "the current plan"."""

    def __init__(self, ctx: Any):
        self.ctx = ctx
        self._items: dict[str, Playbook] = {}
        home = ctx.state.get("home")
        self._last_path = Path(home) / "last_run.json" if home else None
        self.last_run: dict[str, Any] | None = None
        if self._last_path and self._last_path.exists():
            try:
                saved = json.loads(self._last_path.read_text())
                handles = [v for k, v in (saved.get("result") or {}).items() if k.endswith("_handle") and isinstance(v, str)]
                if not ctx.has("artifacts") or all(ctx.artifacts.exists(x) for x in handles):
                    self.last_run = saved
            except Exception:  # noqa: BLE001 - a stale or corrupt state file is not fatal
                self.last_run = None

    def set_last_run(self, entry: dict[str, Any]) -> None:
        self.last_run = {"finished": time.time(), **entry}
        if self._last_path:
            self._last_path.write_text(json.dumps(self.last_run, default=str))

    def prompt_section(self, _agent: Any = None) -> str:
        lr = self.last_run
        if not lr:
            return ""
        r = lr.get("result") or {}
        hs = ", ".join(f"{k.removesuffix('_handle')}={r[k]}" for k in KEY_HANDLES if r.get(k))
        ev = r.get("ensemble_vs_baseline") or {}
        return ("## Current plan (latest planning run)\n"
                f"run {lr.get('run_id')} ({lr.get('playbook')}) on {lr.get('label') or lr.get('dataset')}; horizon {r.get('horizon')}.\n"
                f"Artifact handles you can pass to tools: {hs}.\n"
                f"Headlines: DQ score {r.get('dq_score_before')}→{r.get('dq_score_after')}, ensemble MASE {ev.get('ensemble_mase')} vs "
                f"{ev.get('baseline_mase')} baseline, coherence gap {r.get('coherence_gap_before')}→{r.get('coherence_gap_after')}. "
                "Use these handles instead of re-running the plan unless the user asks for a new run; quote numbers from tool output.")

    def register(self, pb: Playbook) -> Disposer:
        self._items[pb.name] = pb
        return Disposer(lambda: self._items.pop(pb.name, None), label=f"playbook:{pb.name}")

    def get(self, name: str) -> Playbook:
        key = name.replace("-", "_")
        if key not in self._items:
            raise HarnessError(f"unknown playbook '{name}' (available: {', '.join(sorted(self._items))})", code="UNKNOWN_PLAYBOOK")
        return self._items[key]

    def list(self) -> list[dict[str, Any]]:
        return [{"name": p.name, "description": p.description, "steps": p.steps_outline,
                 "params": p.Params.model_json_schema().get("properties", {})} for p in self._items.values()]

    async def run(self, name: str, params: dict[str, Any] | BaseModel | None = None, *, session: Any | None = None,
                  agent: str = "playbook") -> dict[str, Any]:
        pb = self.get(name)
        p = params if isinstance(params, BaseModel) else pb.Params(**(params or {}))
        run = PlaybookRun(self.ctx, pb.name, session=session, agent=agent)
        t0 = time.time()
        self.ctx.events.emit_nowait("playbook/start", {"run_id": run.run_id, "playbook": pb.name, "params": p.model_dump()})
        status, error, result = "ok", None, {}
        try:
            result = await pb.fn(run, p)
        except StepFailed as e:
            status, error = "failed", str(e)
        out = {"run_id": run.run_id, "playbook": pb.name, "status": status, "error": error,
               "seconds": round(time.time() - t0, 1), "result": result,
               "steps": [{k: s.get(k) for k in ("n", "tool", "why", "status", "seconds", "artifacts")} for s in run.steps]}
        if status == "ok" and pb.name in PLAN_PLAYBOOKS and result.get("forecast_handle"):
            src = getattr(p, "source", None) or getattr(p, "dataset_handle", None)
            self.set_last_run({"run_id": run.run_id, "playbook": pb.name, "dataset": src, "label": src, "result": result})
        self.ctx.events.emit_nowait("playbook/end", {k: out[k] for k in ("run_id", "playbook", "status", "error", "seconds")})
        if session is not None:
            session.append("playbook_end", {k: out[k] for k in ("run_id", "playbook", "status", "error", "seconds", "result")})
        return out
