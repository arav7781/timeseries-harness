"""Scheduler: cron / interval schedules (DST, Quartz), local jobs (tool, playbook, job code) run by the tick loop, and the
Databricks Jobs backend against a fake workspace client (job spec, entry script, secrets never inlined, run-now, runs)."""

from __future__ import annotations

import asyncio
import json
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from tsharness.kernel.errors import HarnessError
from tsharness.scheduler.cron import Cron, Schedule, ScheduleError
from tsharness.scheduler.databricks import DatabricksJobsBackend, split_sql
from tsharness.scheduler.service import JobAction, JobSpec

# ------------------------------------------------------------------------------------------------ schedules


def test_cron_parse_describe_and_next():
    s = Schedule("0 6 * * MON", None, "UTC")
    assert s.describe() == "every Monday at 06:00"
    assert s.to_quartz() == "0 0 6 ? * MON"
    nxt = s.next_after(datetime(2026, 12, 14, 6, 0, tzinfo=UTC))  # a Monday, exactly 06:00 -> the next Monday
    assert nxt == datetime(2026, 12, 21, 6, 0, tzinfo=UTC)
    assert [t.weekday() for t in s.upcoming(3, after=datetime(2026, 12, 1, tzinfo=UTC))] == [0, 0, 0]

    k = Schedule("30 7 * * 1-5", None, "Asia/Kolkata")
    t = k.next_after(datetime(2026, 12, 18, 3, 0, tzinfo=UTC))  # Friday 08:30 IST already passed -> Monday 07:30 IST
    assert t == datetime(2026, 12, 21, 2, 0, tzinfo=UTC)
    assert "Asia/Kolkata" in k.describe() and k.to_quartz() == "0 30 7 ? * MON-FRI"

    assert Cron.parse("*/15 * * * *").next_after(datetime(2026, 1, 1, 0, 7, tzinfo=UTC)).minute == 15
    assert Schedule("@daily", None, "UTC").to_quartz() == "0 0 0 * * ?"


def test_cron_dst_gap_and_errors():
    ny = Schedule("30 2 * * *", None, "America/New_York")
    # 2027-03-14 02:30 does not exist in New York (clocks jump 02:00 -> 03:00): that day is skipped
    t = ny.next_after(datetime(2027, 3, 13, 12, 0, tzinfo=UTC))
    assert t.astimezone(ny.tz).date().isoformat() == "2027-03-15"
    for bad in ("0 6 * *", "61 * * * *", "0 6 1 * MON", "0 6 * * MON/2"):
        with pytest.raises(ScheduleError):
            s = Schedule(bad, None, "UTC")
            s.next_after(datetime(2026, 1, 1, tzinfo=UTC))
            s.to_quartz()
    with pytest.raises(ScheduleError):
        Schedule(None, None, "UTC").next_after(datetime(2026, 1, 1, tzinfo=UTC))
    with pytest.raises(ScheduleError):
        Schedule("0 6 * * *", None, "Mars/Olympus").next_after(datetime(2026, 1, 1, tzinfo=UTC))


def test_interval_schedule():
    s = Schedule(None, "every 6h", "UTC")
    anchor = datetime(2026, 1, 1, 0, 0, tzinfo=UTC)
    assert s.next_after(datetime(2026, 1, 1, 7, 0, tzinfo=UTC), anchor=anchor) == datetime(2026, 1, 1, 12, 0, tzinfo=UTC)
    assert s.to_quartz() == "0 0 */6 * * ?"
    with pytest.raises(ScheduleError):
        Schedule(None, "7m", "UTC").to_quartz()  # 60 is not a multiple of 7: Databricks cannot express it


def test_split_sql_keeps_quoted_semicolons():
    assert split_sql("SELECT 'a;b' AS x; -- note; here\nOPTIMIZE t;\n\n") == ["SELECT 'a;b' AS x", "OPTIMIZE t"]


# ------------------------------------------------------------------------------------------------ local jobs


@pytest.fixture
def h(make_harness):
    return make_harness(profile="default", mode="auto_approve")


async def _drain(svc) -> None:
    while svc._tasks:
        await asyncio.gather(*list(svc._tasks), return_exceptions=True)


def test_local_tool_job_runs_on_tick(h):
    svc = h.ctx.jobs
    job = asyncio.run(svc.save(JobSpec(name="Connections check", action=JobAction(tool="list_connections"), every="15m")))
    assert job["target"] == "local" and job["when"] and len(job["next_runs"]) == 3

    async def go():
        assert await svc.tick(datetime.now(UTC)) == []  # not due yet
        started = await svc.tick(datetime.now(UTC) + timedelta(minutes=16))
        await _drain(svc)
        return started

    assert asyncio.run(go()) == [job["id"]]
    runs = svc.store.runs(job["id"])
    assert len(runs) == 1 and runs[0]["status"] == "ok" and runs[0]["trigger"] == "schedule"
    assert svc.get(job["id"]).last_run["status"] == "ok"
    # reloaded from disk
    from tsharness.scheduler.service import JobStore

    assert job["id"] in JobStore(svc.store.root).jobs


def test_job_validation(h):
    svc = h.ctx.jobs
    with pytest.raises(ValueError):
        JobAction(tool="a", playbook="b")
    for spec, msg in [
        (JobSpec(name="x", action=JobAction(tool="no_such_tool"), every="1h"), "unknown tool"),
        (JobSpec(name="x", action=JobAction(tool="schedule_job"), every="1h"), "cannot manage"),
        (JobSpec(name="x", action=JobAction(tool="list_connections"), cron="0 25 * * *"), "hour"),
        (JobSpec(name="x", action=JobAction(code="import os\nos.system('ls')"), every="1h"), "shell"),
        (JobSpec(name="x", action=JobAction(code="SELECT 1", language="sql"), every="1h"), "Databricks"),
        (JobSpec(name="x", action=JobAction(code="from pyspark.sql import SparkSession", language="pyspark"), every="1h"), "Spark"),
    ]:
        p = svc.plan(spec)
        assert not p["ok"] and any(msg in x for x in p["problems"]), (msg, p["problems"])
        with pytest.raises(HarnessError):
            asyncio.run(svc.save(spec))
    assert svc.list() == []


def test_local_code_job_runs_without_secrets(h, monkeypatch):
    monkeypatch.setenv("TSH_SECRET_LAKE__ACCOUNT_KEY", "should-not-leak")
    monkeypatch.setenv("SOME_API_KEY", "should-not-leak-either")
    code = ("import json, os\n"
            "leaked = [k for k in os.environ if 'SECRET' in k or 'API_KEY' in k]\n"
            "print(json.dumps({'job': os.environ['TSH_JOB_ID'], 'leaked': leaked, 'total': sum(range(10))}))\n")
    svc = h.ctx.jobs
    job = asyncio.run(svc.save(JobSpec(name="Nightly sum", action=JobAction(code=code), cron="0 2 * * *")))
    assert job["what"].startswith("python code (3 lines)")
    run = asyncio.run(svc.run_now(job["id"]))
    assert run["status"] == "ok", run
    out = json.loads(run["result"]["output_tail"].strip().splitlines()[-1])
    assert out == {"job": job["id"], "leaked": [], "total": 45}

    bad = asyncio.run(svc.save(JobSpec(name="Broken", action=JobAction(code="raise SystemExit('boom')"), every="1d")))
    r = asyncio.run(svc.run_now(bad["id"]))
    assert r["status"] == "failed" and "boom" in r["error"]


def test_recreated_job_does_not_inherit_old_runs(h):
    svc = h.ctx.jobs
    spec = JobSpec(name="Temp check", action=JobAction(code="print(1)"), every="1h")
    first = asyncio.run(svc.save(spec))
    asyncio.run(svc.run_now(first["id"]))
    asyncio.run(svc.run_now(first["id"]))
    assert len(asyncio.run(svc.runs(first["id"]))) == 2
    asyncio.run(svc.delete(first["id"]))
    again = asyncio.run(svc.save(spec))  # same name -> same id, within the same second
    assert again["id"] == first["id"]
    assert asyncio.run(svc.runs(again["id"])) == []
    asyncio.run(svc.run_now(again["id"]))
    assert len(asyncio.run(svc.runs(again["id"]))) == 1
    assert len(svc.store.runs()) >= 3  # the audit log itself keeps every run


def test_scheduler_tools_and_code_handle(h):
    async def go():
        t = h.ctx.tools
        gen = await t.invoke("generate_spark_job", {"kind": "compact", "source": "main.sales.daily", "cluster_by": ["store_id"]})
        assert not gen.is_error, gen.summary
        handle = gen.summary["handle"]
        assert handle.startswith("code_") and gen.summary["check"]["ok"]
        plan = await t.invoke("plan_job", {"name": "Compact sales", "code_handle": handle, "cron": "0 3 * * SUN"})
        # pyspark code cannot run locally (no Spark here): the plan says why, and nothing is saved
        assert not plan.summary["ok"] and "Spark" in " ".join(plan.summary["problems"])
        ok = await t.invoke("plan_job", {"name": "Hello", "code": "print('hi')", "language": "python", "every": "1h"})
        assert ok.summary["ok"] and ok.summary["view"] == "job_plan"
        saved = await t.invoke("schedule_job", {"name": "Hello", "code": "print('hi')", "language": "python", "every": "1h"})
        assert not saved.is_error and saved.summary["job"]["id"] == "hello"
        lst = await t.invoke("list_jobs", {})
        assert [j["id"] for j in lst.summary["jobs"]] == ["hello"]
        paused = await t.invoke("pause_job", {"job_id": "hello", "enabled": False})
        assert paused.summary["job"]["enabled"] is False and paused.summary["job"]["next_runs"] == []
        gone = await t.invoke("delete_job", {"job_id": "hello"})
        assert gone.summary["deleted"] == "hello"

    asyncio.run(go())


# ------------------------------------------------------------------------------------------------ Databricks


class FakeApi:
    def __init__(self):
        self.calls: list[tuple[str, str, dict]] = []
        self.jobs: dict[int, dict] = {}

    def do(self, method, path, body=None, query=None):
        self.calls.append((method, path, body or query or {}))
        if path == "/api/2.1/jobs/create":
            jid = 100 + len(self.jobs)
            self.jobs[jid] = body
            return {"job_id": jid}
        if path == "/api/2.1/jobs/reset":
            if body["job_id"] not in self.jobs:
                raise RuntimeError("Job 1 does not exist.")
            self.jobs[body["job_id"]] = body["new_settings"]
            return {}
        if path == "/api/2.1/jobs/delete":
            self.jobs.pop(body["job_id"], None)
            return {}
        if path == "/api/2.1/jobs/run-now":
            return {"run_id": 777}
        if path == "/api/2.1/jobs/runs/list":
            return {"runs": [{"run_id": 777, "state": {"life_cycle_state": "TERMINATED", "result_state": "SUCCESS"},
                              "start_time": 1_765_000_000_000, "end_time": 1_765_000_060_000, "run_duration": 60_000,
                              "trigger": "PERIODIC", "run_page_url": "https://x/run/777"},
                             {"run_id": 778, "state": {"life_cycle_state": "RUNNING"}, "start_time": 1_765_000_100_000}]}
        return {}


class FakeFiles:
    def __init__(self):
        self.uploads: dict[str, bytes] = {}

    def upload(self, path, data, overwrite=False):
        self.uploads[path] = data.read()


class FakeWorkspace:
    def __init__(self):
        self.api_client, self.files = FakeApi(), FakeFiles()


@pytest.fixture
def dbx(h, tmp_path):
    ws = FakeWorkspace()
    wheel = tmp_path / "wheels" / "tsharness-9.9.9-py3-none-any.whl"
    wheel.parent.mkdir()
    wheel.write_bytes(b"PK fake wheel")
    svc = h.ctx.jobs
    h.ctx.track(svc.register_backend(DatabricksJobsBackend(client_factory=lambda conn: ws, wheel_builder=lambda out: wheel)))
    conns = h.ctx.connectors
    h.ctx.track(conns.configure("dbx", "databricks", server_hostname="adb-123.azuredatabricks.net", http_path="/sql/1.0/warehouses/abc",
                                access_token="test-pat-value"))
    h.ctx.track(conns.configure("lake", "adls", account_name="acct", container="raw", auth="account_key", account_key="test-account-key"))
    return svc, ws


def test_databricks_plan_deploy_run_and_delete(dbx):
    svc, ws = dbx
    opts = {"connection": "dbx", "wheel": "/Volumes/main/planning/tsh", "secret_scope": "tsh", "notify": "ops@example.com"}
    spec = JobSpec(name="Weekly forecast", cron="0 6 * * MON", timezone="Asia/Kolkata", target="databricks", target_options=opts,
                   action=JobAction(tool="load_table", params={"source": "connector:lake", "object": "tables/sales"}))
    plan = svc.plan(spec)
    assert plan["ok"], plan["problems"]
    d = plan["deploy"]
    assert d["job_settings"]["schedule"] == {"quartz_cron_expression": "0 0 6 ? * MON", "timezone_id": "Asia/Kolkata", "pause_status": "UNPAUSED"}
    assert d["job_settings"]["environments"][0]["spec"]["dependencies"][0].startswith("/Volumes/main/planning/tsh/tsharness-")
    assert d["secrets"]["keys"] == ["TSH_SECRET_LAKE__ACCOUNT_KEY"] and "put-secret tsh TSH_SECRET_LAKE__ACCOUNT_KEY" in d["secrets"]["how"][0]
    text = d["entry_script"]["text"]
    assert "test-account-key" not in text and "test-pat-value" not in text and "${env:TSH_SECRET_LAKE__ACCOUNT_KEY}" in text
    compile(text, "entry", "exec")

    # no secret scope -> the plan names the problem
    bad = svc.plan(spec.model_copy(update={"target_options": {**opts, "secret_scope": None}}))
    assert not bad["ok"] and "secret_scope" in " ".join(bad["problems"])

    job = asyncio.run(svc.save(spec))
    assert job["remote"]["job_id"] == 100 and job["remote"]["url"] == "https://adb-123.azuredatabricks.net/jobs/100"
    assert list(ws.files.uploads) == ["/Volumes/main/planning/tsh/tsharness-9.9.9-py3-none-any.whl"]
    paths = [c[1] for c in ws.api_client.calls]
    assert paths == ["/api/2.0/workspace/mkdirs", "/api/2.0/workspace/import", "/api/2.1/jobs/create"]
    created = ws.api_client.jobs[100]
    assert created["tasks"][0]["spark_python_task"]["python_file"] == "/Workspace/Shared/tsharness/tsh_job_weekly_forecast.py"
    assert created["email_notifications"] == {"on_failure": ["ops@example.com"]}
    assert "test-account-key" not in json.dumps(ws.api_client.calls)

    # saving again updates the same Databricks job; pausing updates its schedule
    asyncio.run(svc.save(spec.model_copy(update={"cron": "0 7 * * MON"}), job["id"]))
    assert ws.api_client.calls[-1][1] == "/api/2.1/jobs/reset" and ws.api_client.jobs[100]["schedule"]["quartz_cron_expression"] == "0 0 7 ? * MON"
    asyncio.run(svc.set_enabled(job["id"], False))
    assert ws.api_client.calls[-1][1] == "/api/2.1/jobs/update" and ws.api_client.calls[-1][2]["new_settings"]["schedule"]["pause_status"] == "PAUSED"

    run = asyncio.run(svc.run_now(job["id"]))
    assert run["status"] == "submitted" and run["url"].endswith("/jobs/100/runs/777")
    runs = asyncio.run(svc.runs(job["id"]))
    assert [r["status"] for r in runs] == ["ok", "running"] and runs[0]["seconds"] == 60.0

    out = asyncio.run(svc.delete(job["id"]))
    assert out["remote_removed"] and 100 not in ws.api_client.jobs
    assert any(c[1] == "/api/2.0/workspace/delete" for c in ws.api_client.calls)


def test_databricks_code_and_sql_jobs(dbx):
    svc, ws = dbx
    opts = {"connection": "dbx", "compute": "existing_cluster", "cluster_id": "0101-abc"}
    code = "from pyspark.sql import SparkSession\nspark = SparkSession.builder.getOrCreate()\nspark.sql('OPTIMIZE main.sales.daily')\n"
    job = asyncio.run(svc.save(JobSpec(name="Compact", cron="0 3 * * SUN", target="databricks", target_options=opts,
                                       action=JobAction(code=code, language="pyspark"))))
    assert ws.files.uploads == {}  # code jobs need no harness wheel
    created = ws.api_client.jobs[job["remote"]["job_id"]]
    assert created["tasks"][0]["existing_cluster_id"] == "0101-abc" and "libraries" not in created["tasks"][0]
    imported = next(c for c in ws.api_client.calls if c[1] == "/api/2.0/workspace/import")[2]
    import base64

    body = base64.b64decode(imported["content"]).decode()
    assert body.endswith(code) and body.startswith("# Scheduled by TimeSeries Harness")

    sql = asyncio.run(svc.save(JobSpec(name="Vacuum", cron="0 4 * * SUN", target="databricks", target_options={"connection": "dbx"},
                                       action=JobAction(code="OPTIMIZE main.sales.daily; VACUUM main.sales.daily RETAIN 168 HOURS", language="sql"))))
    plan_text = svc.plan(JobSpec(name="Vacuum", cron="0 4 * * SUN", target="databricks", target_options={"connection": "dbx"},
                                 action=JobAction(code="OPTIMIZE main.sales.daily; VACUUM main.sales.daily RETAIN 168 HOURS", language="sql")),
                         sql["id"])["deploy"]["entry_script"]["text"]
    assert "STATEMENTS = ['OPTIMIZE main.sales.daily', 'VACUUM main.sales.daily RETAIN 168 HOURS']" in plan_text
    compile(plan_text, "sql_entry", "exec")
    with pytest.raises(HarnessError, match="deletes data"):
        asyncio.run(svc.save(JobSpec(name="Drop", every="1d", target="databricks", target_options={"connection": "dbx"},
                                     action=JobAction(code="DROP TABLE main.sales.daily", language="sql"))))


def test_agent_tasks_stay_local(dbx):
    svc, _ = dbx
    p = svc.plan(JobSpec(name="Summary", every="1d", target="databricks", target_options={"connection": "dbx", "wheel": "tsharness"},
                         action=JobAction(agent_task="Summarize exceptions")))
    assert not p["ok"] and any("agent requests run in this harness" in x for x in p["problems"])


def test_jobs_api(h):
    from fastapi.testclient import TestClient

    from tsharness.interfaces.api.app import create_app

    with TestClient(create_app(h)) as c:
        d = c.get("/api/jobs").json()
        assert d["jobs"] == [] and {t["id"] for t in d["targets"]} >= {"local", "databricks"}
        assert "weekly_forecast" in {p["name"] for p in d["playbooks"]}
        body = {"name": "Ping", "action": {"code": "print('pong')"}, "every": "30m"}
        p = c.post("/api/jobs/plan", json=body).json()
        assert p["ok"] and p["job"]["when"]
        j = c.post("/api/jobs", json=body).json()
        assert j["id"] == "ping"
        assert c.post("/api/jobs", json={"name": "Bad", "action": {"tool": "nope"}, "every": "1h"}).status_code == 422
        r = c.post("/api/jobs/ping/run").json()
        assert r.get("started") or r.get("status")
        for _ in range(100):
            runs = c.get("/api/jobs/ping/runs").json()["runs"]
            if runs and runs[0]["status"] != "running":
                break
            import time

            time.sleep(0.1)
        assert runs[0]["status"] == "ok"
        assert c.post("/api/jobs/ping/enabled", json={"enabled": False}).json()["enabled"] is False
        assert c.delete("/api/jobs/ping").json()["deleted"] == "ping"
        assert c.get("/api/jobs/ping/runs").status_code == 404
        assert Path(h.ctx.jobs.store.root, "runs.jsonl").exists()
