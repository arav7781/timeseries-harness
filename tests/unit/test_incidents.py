"""Job run monitoring and incidents: every tool call of a run is recorded; a failure opens one incident (repeats update it,
the next clean run resolves it); sinks file it in Azure DevOps or post it to a webhook."""

from __future__ import annotations

import asyncio
import base64
import json

import httpx
import pytest
from fastapi.testclient import TestClient
from pydantic import BaseModel

from tsharness.core.tools.definition import Risk, ToolResult, ToolRunContext, tool
from tsharness.interfaces.api.app import create_app
from tsharness.kernel.errors import HarnessError
from tsharness.scheduler.incidents import report_html, report_md
from tsharness.scheduler.service import JobAction, JobSpec
from tsharness.scheduler.sinks import AzureDevOpsSink, WebhookSink


class FlakyArgs(BaseModel):
    fail: bool = True


@tool("flaky_source", risk=Risk.READ, args=FlakyArgs)
def flaky_source(args: FlakyArgs, run: ToolRunContext) -> ToolResult:
    """Reads a source; fails on demand."""
    if args.fail:
        raise HarnessError("unknown connection 'lake' (available: none)", code="UNKNOWN_CONNECTION")
    return ToolResult(summary={"rows": 10})


@pytest.fixture
def h(make_harness):
    h = make_harness(profile="default", mode="auto_approve")
    h.ctx.tools.register(flaky_source)
    return h


def test_failed_tool_job_opens_one_incident_and_recovers(h):
    jobs, inc_svc = h.ctx.jobs, h.ctx.incidents
    job = asyncio.run(jobs.save(JobSpec(name="Nightly lake read", action=JobAction(tool="flaky_source", params={"fail": True}), every="1h")))
    r1 = asyncio.run(jobs.run_now(job["id"]))
    assert r1["status"] == "failed" and r1["tools"]["calls"] == 1 and r1["tools"]["failed_tools"] == ["flaky_source"]
    inc = inc_svc.get(r1["incident_id"])
    assert inc["severity"] == "high" and inc["status"] == "open" and "flaky_source" in inc["title"]
    assert inc["failed_calls"][0]["error"]["code"] == "UNKNOWN_CONNECTION" and "missing" in inc["hint"]
    md = report_md(inc)
    assert "## What failed" in md and "UNKNOWN_CONNECTION" in md and "| # | tool | result |" in md
    assert "<script" not in report_html({**inc, "title": "<script>x</script>"})

    r2 = asyncio.run(jobs.run_now(job["id"]))  # the same failure again: one incident, two occurrences
    assert r2["incident_id"] == inc["id"] and inc_svc.get(inc["id"])["occurrences"] == 2
    assert len(inc_svc.list("active")) == 1

    asyncio.run(jobs.save(JobSpec(name="Nightly lake read", action=JobAction(tool="flaky_source", params={"fail": False}), every="1h"), job["id"]))
    r3 = asyncio.run(jobs.run_now(job["id"]))
    assert r3["status"] == "ok" and "incident_id" not in r3
    done = inc_svc.get(inc["id"])
    assert done["status"] == "resolved" and done["history"][-1]["by"] == "harness"
    assert jobs.store.runs(job["id"])[0]["tools"]["calls"] == 1  # the run log keeps the monitor's summary


def test_agent_task_tool_failure_is_seen(make_harness):
    h = make_harness(profile="default", mode="auto_approve", script=[
        {"tool_calls": [{"name": "flaky_source", "arguments": {"fail": True}}]},
        {"text": "The lake connection is missing, so nothing was read."},
    ])
    h.ctx.tools.register(flaky_source)
    jobs = h.ctx.jobs
    job = asyncio.run(jobs.save(JobSpec(name="Morning summary", action=JobAction(agent_task="Read the lake and summarize"), cron="0 7 * * *")))
    seen = []
    h.ctx.events.on("job/progress", lambda e: seen.append(e))
    run = asyncio.run(jobs.run_now(job["id"]))
    assert run["status"] == "ok" and run["tools"]["failed"] >= 1, run  # the agent recovered, but the failure is not hidden
    inc = h.ctx.incidents.get(run["incident_id"])
    assert inc["severity"] == "medium" and inc["failed_calls"][0]["tool"] == "flaky_source" and inc["session_id"]
    assert seen and seen[0]["job_id"] == job["id"] and seen[0]["tool"] == "flaky_source" and seen[0]["ok"] is False


def _ado(handler):
    return AzureDevOpsSink(organization="contoso", project="Supply Chain", auth="pat", pat_token="pat-value-123",
                           tags=["tsh"], transport=httpx.MockTransport(handler))


def test_azure_devops_sink_files_comments_and_tests(h):
    calls = []

    def handler(req: httpx.Request) -> httpx.Response:
        calls.append(req)
        if req.method == "POST" and "/_apis/wit/workitems/$Bug" in req.url.raw_path.decode():
            return httpx.Response(200, json={"id": 42, "_links": {"html": {"href": "https://dev.azure.com/contoso/Supply%20Chain/_workitems/edit/42"}}})
        if req.method == "POST" and "/comments" in req.url.path:
            return httpx.Response(200, json={"id": 1})
        if req.method == "GET" and req.url.path.endswith("/_apis/projects/Supply Chain"):
            return httpx.Response(200, json={"name": "Supply Chain"})
        if req.method == "GET" and "/workitemtypes/Bug" in req.url.path:
            return httpx.Response(200, json={"name": "Bug"})
        return httpx.Response(404, json={"message": "nope"})

    sink = _ado(handler)
    h.ctx.incidents.register_sink(sink)
    jobs = h.ctx.jobs
    job = asyncio.run(jobs.save(JobSpec(name="Lake read", action=JobAction(tool="flaky_source"), every="1h")))
    run = asyncio.run(jobs.run_now(job["id"]))
    inc = h.ctx.incidents.get(run["incident_id"])
    d = inc["deliveries"][0]
    assert d["status"] == "sent" and d["ref"] == "Bug #42" and d["url"].endswith("/edit/42")
    create = calls[0]
    assert create.url.raw_path.decode().startswith("/contoso/Supply%20Chain/_apis/wit/workitems/$Bug")
    assert create.headers["content-type"] == "application/json-patch+json"
    assert create.headers["authorization"] == "Basic " + base64.b64encode(b":pat-value-123").decode()
    ops = {o["path"]: o["value"] for o in json.loads(create.content)}
    assert ops["/fields/System.Title"] == inc["title"] and "UNKNOWN_CONNECTION" in ops["/fields/Microsoft.VSTS.TCM.ReproSteps"]
    assert ops["/fields/System.Tags"] == "tsh; severity-high; job-lake_read"

    asyncio.run(jobs.run_now(job["id"]))  # repeat -> a comment on work item 42, not a new one
    assert sum(1 for c in calls if c.method == "POST" and "/workitems/$" in c.url.raw_path.decode()) == 1
    assert any("/workItems/42/comments" in c.url.path for c in calls)

    assert asyncio.run(h.ctx.incidents.test_sink("azure_devops"))["ok"] is True
    signin = _ado(lambda r: httpx.Response(203, text="<html>Sign In</html>"))
    with pytest.raises(HarnessError, match="credentials"):
        asyncio.run(signin.test())


def test_azure_devops_retries_without_repro_steps():
    bodies = []

    def handler(req: httpx.Request) -> httpx.Response:
        body = json.loads(req.content)
        bodies.append(body)
        if any(o["path"].endswith("ReproSteps") for o in body):
            return httpx.Response(400, json={"message": "TF51535: Cannot find field Microsoft.VSTS.TCM.ReproSteps."})
        return httpx.Response(200, json={"id": 7})

    out = asyncio.run(_ado(handler).open({"title": "t", "severity": "high", "job_id": "j"}, "md", "<p>html</p>"))
    assert out["ref"] == "Bug #7" and len(bodies) == 2


def test_webhook_sink_and_incident_api(h):
    posted = []
    hook = WebhookSink(webhook_url="https://hooks.example.test/x", style="slack",
                       transport=httpx.MockTransport(lambda r: (posted.append(json.loads(r.content)), httpx.Response(200))[1]))
    h.ctx.incidents.register_sink(hook)
    job = asyncio.run(h.ctx.jobs.save(JobSpec(name="Lake read", action=JobAction(tool="flaky_source"), every="1h")))
    run = asyncio.run(h.ctx.jobs.run_now(job["id"]))
    assert posted and posted[0]["text"].startswith("🔴 [high] Lake read failed at flaky_source")
    iid = run["incident_id"]
    with TestClient(create_app(h)) as c:
        body = c.get("/api/incidents?status=active").json()
        assert body["active"] == 1 and body["incidents"][0]["id"] == iid and {s["id"] for s in body["sinks"]} == {"webhook"}
        one = c.get(f"/api/incidents/{iid}").json()
        assert "## Tool calls" in one["report_markdown"] and one["incident"]["deliveries"][0]["status"] == "sent"
        assert c.post(f"/api/incidents/{iid}/status", json={"status": "acknowledged", "note": "looking"}).json()["incident"]["status"] == "acknowledged"
        assert any("acknowledged" in p["text"] for p in posted[1:])
        r = c.get(f"/api/incidents/{iid}/report.md")
        assert r.status_code == 200 and "attachment" in r.headers["content-disposition"] and r.text.startswith("# Lake read failed")
        assert c.post(f"/api/incidents/{iid}/status", json={"status": "bogus"}).status_code == 422
        assert c.get("/api/incidents/inc_nope").status_code == 404


class PublishArgs(BaseModel):
    table: str = "gold/demand_forecast"


@tool("publish_table", risk=Risk.WRITE, args=PublishArgs)
def publish_table(args: PublishArgs, run: ToolRunContext) -> ToolResult:
    """Writes a table (needs approval)."""
    return ToolResult(summary={"published": args.table})


def test_job_waiting_for_approval_is_shown_live(make_harness):
    h = make_harness(profile="default", mode="interactive")
    h.ctx.tools.register(publish_table)
    jobs, seen, progress = h.ctx.jobs, {}, []
    h.ctx.events.on("job/progress", lambda e: progress.append(e))
    job = asyncio.run(jobs.save(JobSpec(name="Publish gold", action=JobAction(tool="publish_table"), every="1h")))

    def approve(req):  # the approver sees the job marked as waiting on exactly this request
        seen["live"] = jobs.describe(jobs.get(job["id"]))["live"]
        return True

    h.ctx.approvals.set_handler(approve)
    r = asyncio.run(jobs.run_now(job["id"]))
    assert r["status"] == "ok" and r["tools"]["failed"] == 0
    w = seen["live"]["waiting"]
    assert w["tool"] == "publish_table" and w["approval_id"] and w["risk"].endswith("write")
    assert progress[0]["waiting"]["tool"] == "publish_table" and progress[-1]["waiting"] is None


async def test_optional_step_without_its_plugin_is_skipped_not_failed(make_harness):
    from tsharness.playbooks.base import PlaybookRun

    h = make_harness(profile="default", mode="auto_approve")
    run = PlaybookRun(ctx=h.ctx, playbook="t")
    assert await run.call("no_such_tool", "optional extra", optional=True) == {}
    assert run.steps[0]["status"] == "skipped" and "not loaded" in run.steps[0]["summary"]["skipped"]


def test_incident_headline_shortens_local_paths_and_cuts_at_a_word():
    from tsharness.scheduler.incidents import headline

    msg = ("Delta table 'bronze/pos_feed_eu' not found or unreadable: Local path "
           "\"/srv/acme/workspace/lakehouse/bronze/pos_feed_eu\" does not exist or you don't have access.\nTraceback ...")
    out = headline(msg)
    assert "/srv/acme" not in out and "…/bronze/pos_feed_eu" in out and "Traceback" not in out
    assert headline("see https://dev.azure.com/org/project/_workitems/edit/1") == "see https://dev.azure.com/org/project/_workitems/edit/1"
    assert headline(r"cannot open C:\Users\me\data\sales.parquet") == "cannot open …/data/sales.parquet"
    long = headline("word " * 60, limit=40)
    assert long.endswith("…") and len(long) <= 41 and not long[:-1].endswith(" ")
    assert headline(None) == "" and headline("  \n ") == ""
