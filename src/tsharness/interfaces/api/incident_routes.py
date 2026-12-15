"""REST for incidents from scheduled job runs: list, one incident with its report, the report as a Markdown file,
acknowledge / resolve / reopen, send again to a sink, and the sinks (Azure DevOps, webhook) with a test."""

from __future__ import annotations

from typing import Any

from fastapi import Body, FastAPI, HTTPException
from fastapi.responses import PlainTextResponse

from tsharness.kernel.errors import HarnessError
from tsharness.scheduler.incidents import report_md


def register_incident_routes(app: FastAPI, h: Any, ok: Any) -> None:
    ctx = h.ctx

    def svc() -> Any:
        if not ctx.has("incidents"):
            raise HTTPException(409, "the incidents plugin is off (Plugins → incidents)")
        return ctx.incidents

    def get(iid: str) -> dict[str, Any]:
        try:
            return svc().get(iid)
        except HarnessError as e:
            raise HTTPException(404, str(e)) from e

    @app.get("/api/incidents")
    def incidents(status: str = "all", job_id: str | None = None, limit: int = 50) -> Any:
        s = svc()
        items = s.list(None if status == "all" else status, job_id, max(1, min(limit, 200)))
        return ok({"incidents": [s.brief(i) for i in items], "active": len(s.list("active")), "sinks": s.sinks_info()})

    @app.get("/api/incidents/sinks")
    def sinks() -> Any:
        return ok({"sinks": svc().sinks_info()})

    @app.post("/api/incidents/sinks/{sink_id}/test")
    async def test_sink(sink_id: str) -> Any:
        try:
            return ok(await svc().test_sink(sink_id))
        except HarnessError as e:
            raise HTTPException(404, str(e)) from e

    @app.get("/api/incidents/{iid}")
    def incident(iid: str) -> Any:
        inc = get(iid)
        return ok({"incident": inc, "report_markdown": report_md(inc)})

    @app.get("/api/incidents/{iid}/report.md")
    def report(iid: str) -> Any:
        inc = get(iid)
        return PlainTextResponse(report_md(inc), media_type="text/markdown",
                                 headers={"Content-Disposition": f'attachment; filename="incident-{inc["id"]}.md"'})

    @app.post("/api/incidents/{iid}/status")
    async def status(iid: str, body: dict[str, Any] = Body(...)) -> Any:  # noqa: B008
        get(iid)
        try:
            inc = await svc().set_status(iid, str(body.get("status") or ""), by="user", note=(body.get("note") or None))
        except HarnessError as e:
            raise HTTPException(422, str(e)) from e
        return ok({"incident": svc().brief(inc)})

    @app.post("/api/incidents/{iid}/send")
    async def send(iid: str, body: dict[str, Any] = Body(...)) -> Any:  # noqa: B008
        get(iid)
        try:
            inc = await svc().resend(iid, str(body.get("sink") or ""))
        except HarnessError as e:
            raise HTTPException(404, str(e)) from e
        return ok({"incident": svc().brief(inc)})
