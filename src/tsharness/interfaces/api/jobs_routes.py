"""REST for scheduled jobs (the Schedules tab): list, plan (dry run), save, pause / resume, run now, runs, delete.

These are explicit user actions in the UI, so they call ``ctx.jobs`` directly (the agent goes through the approval-gated
``schedule_job`` tool instead). Errors come back as a message plus a hint, with secrets redacted."""

from __future__ import annotations

import asyncio
from typing import Any

from fastapi import Body, FastAPI, HTTPException

from tsharness.interfaces.api.settings_routes import explain
from tsharness.kernel.errors import HarnessError
from tsharness.scheduler.service import JobSpec


def register_jobs_routes(app: FastAPI, h: Any, ok: Any) -> None:
    ctx = h.ctx
    tasks: set[asyncio.Task[Any]] = set()

    def svc() -> Any:
        if not ctx.has("jobs"):
            raise HTTPException(409, "the scheduler plugin is disabled (Data & plugins > Plugins)")
        return ctx.jobs

    def fail(e: Exception) -> HTTPException:
        if isinstance(e, HarnessError) and e.code in ("UNKNOWN_JOB",):
            return HTTPException(404, str(e))
        if isinstance(e, HarnessError) and e.code in ("BAD_JOB", "UNKNOWN_TARGET", "NOT_DEPLOYED", "UNKNOWN_CONNECTION", "NO_SOURCE"):
            return HTTPException(422, str(e))
        x = explain(e)
        return HTTPException(502, x["error"] + (f" — {x['hint']}" if x.get("hint") else ""))

    def spec_of(body: dict[str, Any]) -> JobSpec:
        try:
            return JobSpec.model_validate(body.get("spec") or body)
        except Exception as e:  # noqa: BLE001 - pydantic detail, shown to the user
            raise HTTPException(422, str(e).split("\n", 1)[-1][:600]) from e

    @app.get("/api/jobs")
    def list_jobs() -> Any:
        s = svc()
        conns = []
        if ctx.has("connectors"):
            conns = [{"name": c["name"], "kind": c["kind"]} for c in ctx.connectors.list()]
        return ok({"jobs": [s.describe(j, runs=5) for j in s.list()], "targets": s.targets(),
                   "playbooks": ctx.playbooks.list() if ctx.has("playbooks") else [], "connections": conns,
                   "local_runner": getattr(s, "runner", "off")})

    @app.post("/api/jobs/plan")
    def plan(body: dict[str, Any] = Body(...)) -> Any:
        try:
            return ok(svc().plan(spec_of(body), body.get("job_id")))
        except HTTPException:
            raise
        except Exception as e:  # noqa: BLE001
            raise fail(e) from e

    @app.post("/api/jobs")
    async def save(body: dict[str, Any] = Body(...)) -> Any:
        try:
            return ok(await svc().save(spec_of(body), body.get("job_id"), actor="web"))
        except HTTPException:
            raise
        except Exception as e:  # noqa: BLE001
            raise fail(e) from e

    @app.post("/api/jobs/{job_id}/enabled")
    async def enabled(job_id: str, body: dict[str, Any] = Body(...)) -> Any:
        try:
            return ok(await svc().set_enabled(job_id, bool(body.get("enabled")), actor="web"))
        except Exception as e:  # noqa: BLE001
            raise fail(e) from e

    @app.post("/api/jobs/{job_id}/run")
    async def run_now(job_id: str) -> Any:
        s = svc()
        try:
            job = s.get(job_id)
            if job.target == "local":  # a local run can take minutes: start it, the UI follows job/* events
                t = asyncio.ensure_future(s.execute(job, trigger="manual"))
                tasks.add(t)
                t.add_done_callback(tasks.discard)
                return ok({"started": True, "job_id": job_id, "target": "local"})
            return ok(await s.run_now(job_id))
        except Exception as e:  # noqa: BLE001
            raise fail(e) from e

    @app.get("/api/jobs/{job_id}/runs")
    async def runs(job_id: str, limit: int = 20) -> Any:
        try:
            return ok({"runs": await svc().runs(job_id, limit)})
        except Exception as e:  # noqa: BLE001
            raise fail(e) from e

    @app.delete("/api/jobs/{job_id}")
    async def delete(job_id: str) -> Any:
        try:
            return ok(await svc().delete(job_id, actor="web"))
        except Exception as e:  # noqa: BLE001
            raise fail(e) from e
