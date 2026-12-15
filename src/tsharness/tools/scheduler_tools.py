"""Scheduler plugin: provides ``ctx.jobs`` and the tools the agent uses to schedule work.

A job runs a playbook, any tool, or a request to the agent, on a cron / interval schedule, either here (``local``,
while ``tsh serve`` or ``tsh jobs daemon`` runs) or as a Databricks Job (``databricks``, through a Databricks
connection). Backends are plugins too: ``ctx.jobs.register_backend(...)`` adds e.g. Azure Data Factory or AWS.

Only one process runs local jobs per state folder (a lock file), so two servers on one project never double-run."""

from __future__ import annotations

import contextlib
import os
from pathlib import Path
from typing import Any

from pydantic import BaseModel, Field

from tsharness.core.tools.definition import Risk, ToolResult, ToolRunContext, tool
from tsharness.kernel.context import Context
from tsharness.kernel.effects import Disposer
from tsharness.kernel.plugin import Plugin
from tsharness.scheduler.databricks import DatabricksJobsBackend
from tsharness.scheduler.incidents import on_approval_requested, on_tool_result
from tsharness.scheduler.service import JobAction, JobService, JobSpec


class _RunLock:
    """An exclusive, non-blocking lock on ``<root>/scheduler.lock`` held while this process runs local jobs."""

    def __init__(self, path: Path):
        self.path, self.fh = path, None

    def acquire(self) -> bool:
        try:
            import fcntl
        except ImportError:  # Windows: no lock, one server per project is the rule there
            return True
        fh = self.path.open("a+")
        try:
            fcntl.flock(fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            fh.close()
            return False
        fh.seek(0)
        fh.truncate()
        fh.write(str(os.getpid()))
        fh.flush()
        self.fh = fh
        return True

    def release(self) -> None:
        if self.fh:
            with contextlib.suppress(OSError):
                self.fh.close()
            self.fh = None


class SchedulerPlugin(Plugin):
    name = "scheduler"
    inject = ("tools",)
    optional = ("playbooks", "agents", "sessions", "connectors", "artifacts")
    provides = ("jobs",)
    description = "Scheduled jobs: run playbooks, tools, agent requests or job code (Python / PySpark / SQL) on a cron / interval schedule, here or as Databricks Jobs."

    class Config(BaseModel):
        path: str | None = Field(default=None, description="Folder for jobs.json and runs.jsonl (default <home>/scheduler)")
        tick_seconds: float = 15.0
        databricks: bool = True

    def apply(self, ctx: Context, config: Config) -> None:
        root = Path(config.path) if config.path else Path(ctx.state.get("home", ".tsh")) / "scheduler"
        svc = JobService(ctx, root, tick_s=config.tick_seconds)
        if config.databricks:
            ctx.track(svc.register_backend(DatabricksJobsBackend()))
        ctx.provide("jobs", svc)
        ctx.track(ctx.events.on("tool/result", on_tool_result, owner=self.name))  # job run monitoring (see scheduler.incidents)
        ctx.track(ctx.events.on("approval/requested", on_approval_requested, owner=self.name))  # "waiting for approval" on the job
        lock = _RunLock(root / "scheduler.lock")
        svc.runner = "off"  # type: ignore[attr-defined]

        async def on_start(*_: Any) -> None:
            # only long-running processes run local jobs (tsh serve / tsh jobs daemon set run_scheduler)
            if not ctx.state.get("run_scheduler"):
                return
            if lock.acquire():
                svc.start()
                svc.runner = "this process"  # type: ignore[attr-defined]
            else:
                svc.runner = "another harness process"  # type: ignore[attr-defined]
                ctx.events.emit_nowait("job/info", {"message": "another harness process on this project runs the local jobs"})

        async def on_stop(*_: Any) -> None:
            await svc.stop()
            lock.release()

        ctx.track(ctx.events.on("harness/start", on_start, owner=self.name))
        ctx.track(ctx.events.on("harness/stop", on_stop, owner=self.name))
        ctx.track(Disposer(lock.release, label="scheduler:lock"))

        class PlanArgs(BaseModel):
            name: str = Field(description="Short name, e.g. 'Weekly forecast'")
            playbook: str | None = Field(default=None, description="Playbook to run, e.g. weekly_forecast or medallion_refresh")
            tool: str | None = Field(default=None, description="Or a tool to run, e.g. scan_exceptions, match_invoices, monitor_forecasts")
            agent_task: str | None = Field(default=None, description="Or a request for the agent (runs here only), e.g. 'Summarize new exceptions'")
            code_handle: str | None = Field(default=None, description="Or job code from generate_spark_job / check_job_code (its handle, code_...)")
            code: str | None = Field(default=None, description="Or job code written inline (Python / PySpark / SQL); it is checked before saving")
            language: str | None = Field(default=None, description="python | pyspark | sql (taken from the code handle when given)")
            params: dict[str, Any] = Field(default_factory=dict, description="Playbook parameters or tool arguments (e.g. {'source': 'connector:lake', 'h': 12})")
            cron: str | None = Field(default=None, description="5-field cron in the timezone, e.g. '0 6 * * MON' (Mondays 06:00), '0 7 * * 1-5', '@daily'")
            every: str | None = Field(default=None, description="Or an interval: '15m', '6h', '1d'")
            timezone: str = Field(default="UTC", description="IANA timezone, e.g. 'Asia/Kolkata', 'America/New_York'")
            target: str = Field(default="local", description="'local' (this harness) or 'databricks' (a Databricks Job via a Databricks connection)")
            target_options: dict[str, Any] = Field(default_factory=dict, description="For databricks: connection (required), compute "
                                                   "(serverless | existing_cluster | new_cluster), cluster_id, wheel (a /Volumes/... folder), "
                                                   "secret_scope, home, approve_writes, notify")
            description: str = ""
            enabled: bool = True
            job_id: str | None = Field(default=None, description="Give an existing job id to change that job instead of adding one")

            def spec(self) -> JobSpec:
                code, lang = self.code, self.language
                if self.code_handle:
                    if not ctx.has("artifacts"):
                        raise ValueError("code handles need the artifact store")
                    doc = ctx.artifacts.get_json(self.code_handle)
                    code, lang = doc["code"], lang or doc.get("language")
                return JobSpec(name=self.name, description=self.description, cron=self.cron, every=self.every, timezone=self.timezone,
                               target=self.target, target_options=self.target_options, enabled=self.enabled,
                               action=JobAction(playbook=self.playbook, tool=self.tool, agent_task=self.agent_task, code=code,
                                                language=lang or "python", params=self.params))

        @tool("plan_job", risk=Risk.READ, concurrency_safe=True, tags=("scheduler",))
        def plan_job(args: PlanArgs, run: ToolRunContext) -> ToolResult:
            """Check a schedule before saving it: when it will run next (plain words + the next times), what runs, and for
            Databricks the exact job definition, entry script, package and secret keys it needs. No side effects; call
            this first, show the user, then schedule_job."""
            return ToolResult(summary={"view": "job_plan", **svc.plan(args.spec(), args.job_id)})

        @tool("schedule_job", risk=Risk.WRITE, timeout_s=900, tags=("scheduler",))
        async def schedule_job(args: PlanArgs, run: ToolRunContext) -> ToolResult:
            """Save a scheduled job (or change one with job_id): a playbook, tool, agent request or job code on a cron /
            interval schedule, run here or deployed as a Databricks Job. Job code is checked first (unsafe calls, hard-coded
            secrets and destructive SQL block it). Needs approval; runs then happen on schedule unattended."""
            out = await svc.save(args.spec(), args.job_id, actor=run.agent if hasattr(run, "agent") else "agent")
            return ToolResult(summary={"view": "job", "job": out})

        @tool("list_jobs", risk=Risk.READ, concurrency_safe=True, tags=("scheduler",))
        def list_jobs(args: BaseModel, run: ToolRunContext) -> ToolResult:
            """List scheduled jobs: what, when (plain words), where, next runs and the last run's status."""
            return ToolResult(summary={"view": "jobs", "jobs": [svc.describe(j, runs=3) for j in svc.list()],
                                       "targets": [{"id": t["id"], "label": t["label"]} for t in svc.targets()],
                                       "local_runner": getattr(svc, "runner", "off")})

        class JobIdArgs(BaseModel):
            job_id: str

        class RunsArgs(BaseModel):
            job_id: str
            limit: int = 10

        @tool("job_runs", risk=Risk.READ, concurrency_safe=True, tags=("scheduler",))
        async def job_runs(args: RunsArgs, run: ToolRunContext) -> ToolResult:
            """Run history of a job (local log, or the Databricks runs with links): status, times, errors, headline results."""
            return ToolResult(summary={"view": "job_runs", "job": svc.describe(svc.get(args.job_id)), "runs": await svc.runs(args.job_id, args.limit)})

        @tool("run_job_now", risk=Risk.WRITE, timeout_s=7200, tags=("scheduler",))
        async def run_job_now(args: JobIdArgs, run: ToolRunContext) -> ToolResult:
            """Run a scheduled job right now (here, or trigger the Databricks Job), outside its schedule."""
            return ToolResult(summary={"view": "job_run", "run": await svc.run_now(args.job_id)})

        class EnableArgs(BaseModel):
            job_id: str
            enabled: bool = Field(description="false pauses the schedule, true resumes it")

        @tool("pause_job", risk=Risk.WRITE, tags=("scheduler",))
        async def pause_job(args: EnableArgs, run: ToolRunContext) -> ToolResult:
            """Pause (enabled=false) or resume (enabled=true) a job's schedule, here and on Databricks."""
            return ToolResult(summary={"view": "job", "job": await svc.set_enabled(args.job_id, args.enabled, actor="agent")})

        @tool("delete_job", risk=Risk.WRITE, tags=("scheduler",))
        async def delete_job(args: JobIdArgs, run: ToolRunContext) -> ToolResult:
            """Delete a scheduled job (and its Databricks Job). Its run history stays in the log."""
            return ToolResult(summary=await svc.delete(args.job_id, actor="agent"))

        for t in (plan_job, schedule_job, list_jobs, job_runs, run_job_now, pause_job, delete_job):
            ctx.track(ctx.tools.register(t))
