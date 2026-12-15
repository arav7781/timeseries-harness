"""Scheduled jobs: what to run (a playbook, any tool, or a request to the agent), when (cron or interval, in a timezone)
and where (a backend: ``local`` runs inside this harness; ``databricks`` deploys a Databricks Job; more backends are
plugins). Jobs and their run history live in ``<home>/scheduler``.

Every run goes through the same governed pipeline as a chat request: tools pass the approval policy and guardrails, and
the run, its result and its errors are logged (``job/started`` / ``job/finished`` events, ``runs.jsonl``)."""

from __future__ import annotations

import asyncio
import json
import re
import threading
import time
import uuid
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Protocol

from pydantic import BaseModel, Field, model_validator

from tsharness.kernel.errors import HarnessError
from tsharness.scheduler.cron import Schedule, ScheduleError
from tsharness.scheduler.incidents import CURRENT_RUN, RunMonitor

ID_RE = re.compile(r"[^a-z0-9]+")


class JobAction(BaseModel):
    """Exactly one of ``playbook``, ``tool``, ``agent_task`` or ``code``."""

    playbook: str | None = Field(default=None, description="A deterministic playbook, e.g. weekly_forecast or medallion_refresh (no LLM needed)")
    tool: str | None = Field(default=None, description="Any harness tool, e.g. scan_exceptions, match_invoices, monitor_forecasts")
    agent_task: str | None = Field(default=None, description="A request for the agent, e.g. 'Summarize this week's exceptions and draft POs'")
    agent: str | None = Field(default=None, description="Agent for agent_task (default: the copilot)")
    code: str | None = Field(default=None, description="Job code (e.g. from generate_spark_job): Python / PySpark, or SQL statements")
    language: str = Field(default="python", description="python (runs here or on Databricks), pyspark or sql (Databricks)")
    params: dict[str, Any] = Field(default_factory=dict, description="Playbook parameters or tool arguments")

    @model_validator(mode="after")
    def _one(self) -> JobAction:
        n = sum(1 for x in (self.playbook, self.tool, self.agent_task, self.code) if x)
        if n != 1:
            raise ValueError("a job runs exactly one thing: give playbook, tool, agent_task or code")
        if self.code and self.language not in ("python", "pyspark", "sql"):
            raise ValueError("language must be python, pyspark or sql")
        return self

    def describe(self) -> str:
        if self.playbook:
            return f"playbook {self.playbook}"
        if self.tool:
            return f"tool {self.tool}"
        if self.code:
            first = next((ln.strip("# ").strip() for ln in self.code.splitlines() if ln.strip()), "")
            return f"{self.language} code ({len(self.code.splitlines())} lines): {first[:70]}"
        return f"ask the agent: {self.agent_task[:80]}" if self.agent_task else ""


class Job(BaseModel):
    id: str
    name: str
    description: str = ""
    action: JobAction
    cron: str | None = None
    every: str | None = None
    timezone: str = "UTC"
    target: str = "local"
    target_options: dict[str, Any] = Field(default_factory=dict)
    enabled: bool = True
    created: float = Field(default_factory=time.time)
    updated: float = Field(default_factory=time.time)
    created_by: str = "user"
    remote: dict[str, Any] | None = None
    last_run: dict[str, Any] | None = None

    def schedule(self) -> Schedule:
        return Schedule(self.cron, self.every, self.timezone)


class JobSpec(BaseModel):
    """What a caller (agent tool, REST, UI, CLI) sends to create or update a job."""

    name: str = Field(description="Short name, e.g. 'Weekly forecast'")
    description: str = ""
    action: JobAction
    cron: str | None = Field(default=None, description="5-field cron, e.g. '0 6 * * MON' (Mondays 06:00); or @daily / @weekly")
    every: str | None = Field(default=None, description="Interval instead of cron: '15m', '6h', '1d'")
    timezone: str = Field(default="UTC", description="IANA timezone the schedule is read in, e.g. 'Asia/Kolkata'")
    target: str = Field(default="local", description="Where it runs: 'local' (this harness) or 'databricks' (a Databricks Job)")
    target_options: dict[str, Any] = Field(default_factory=dict, description="Backend options, e.g. {connection, compute, wheel, secret_scope}")
    enabled: bool = True


def now_utc() -> datetime:
    return datetime.now(UTC)


def iso(t: datetime | float | None) -> str | None:
    if t is None:
        return None
    if isinstance(t, (int, float)):
        t = datetime.fromtimestamp(t, UTC)
    return t.isoformat(timespec="seconds")


class JobBackend(Protocol):
    id: str
    label: str
    description: str

    def options(self) -> list[dict[str, Any]]: ...
    def check(self, job: Job, svc: JobService) -> list[str]: ...
    def plan(self, job: Job, svc: JobService) -> dict[str, Any]: ...
    async def deploy(self, job: Job, svc: JobService) -> dict[str, Any] | None: ...
    async def undeploy(self, job: Job, svc: JobService) -> None: ...
    async def set_enabled(self, job: Job, svc: JobService) -> None: ...
    async def run_now(self, job: Job, svc: JobService) -> dict[str, Any]: ...
    async def runs(self, job: Job, svc: JobService, limit: int) -> list[dict[str, Any]]: ...


class JobStore:
    def __init__(self, root: Path):
        self.root = root
        self.root.mkdir(parents=True, exist_ok=True)
        self.path = root / "jobs.json"
        self.runs_path = root / "runs.jsonl"
        self._lock = threading.Lock()
        self.jobs: dict[str, Job] = {}
        if self.path.exists():
            try:
                self.jobs = {j["id"]: Job.model_validate(j) for j in json.loads(self.path.read_text())}
            except Exception as e:  # noqa: BLE001 - a corrupt file must not stop the harness
                bad = self.path.with_suffix(f".corrupt-{int(time.time())}.json")
                self.path.rename(bad)
                self.jobs = {}
                self.load_error = f"jobs.json could not be read ({e}); moved to {bad.name}"

    def save(self) -> None:
        with self._lock:
            tmp = self.path.with_suffix(".tmp")
            tmp.write_text(json.dumps([j.model_dump(mode="json") for j in self.jobs.values()], indent=2, default=str))
            tmp.replace(self.path)

    def log_run(self, entry: dict[str, Any]) -> None:
        with self._lock, self.runs_path.open("a") as f:
            f.write(json.dumps(entry, default=str) + "\n")

    def runs(self, job_id: str | None = None, limit: int = 50) -> list[dict[str, Any]]:
        if not self.runs_path.exists():
            return []
        out = []
        for line in self.runs_path.read_text().splitlines():
            try:
                r = json.loads(line)
            except json.JSONDecodeError:
                continue
            if r.get("event") == "job_deleted":
                # the log is append-only: a job re-created under a deleted job's id starts with no history
                if job_id is not None and r.get("job_id") == job_id:
                    out.clear()
                continue
            if job_id is None or r.get("job_id") == job_id:
                out.append(r)
        # a run is logged when it starts and again when it ends: keep the latest entry per run
        latest: dict[str, dict[str, Any]] = {}
        for r in out:
            latest[r["run_id"]] = {**latest.get(r["run_id"], {}), **r}
        return sorted(latest.values(), key=lambda r: r.get("started") or "", reverse=True)[:limit]


class LocalBackend:
    id = "local"
    label = "This harness"
    description = "Runs inside this harness while it is serving (tsh serve or tsh jobs daemon). Missed times while it is stopped are skipped."

    def options(self) -> list[dict[str, Any]]:
        return []

    def check(self, job: Job, svc: JobService) -> list[str]:
        a = job.action
        if a.code and a.language == "sql":
            return ["SQL jobs run on Databricks: choose target 'databricks' (or wrap the query in a tool / playbook)"]
        if a.code and a.language == "pyspark":
            import importlib.util

            if importlib.util.find_spec("pyspark") is None:
                return ["PySpark code needs Spark: choose target 'databricks' (pyspark is not installed here)"]
        return []

    def plan(self, job: Job, svc: JobService) -> dict[str, Any]:
        out: dict[str, Any] = {"runs_in": "this harness process", "note": self.description}
        if job.action.code:
            out["code_runs_as"] = (f"a separate Python process (no secrets in its environment), stopped after "
                                   f"{int(job.target_options.get('timeout_minutes') or 30)} min")
        return out

    async def deploy(self, job: Job, svc: JobService) -> dict[str, Any] | None:
        return None

    async def undeploy(self, job: Job, svc: JobService) -> None:
        return None

    async def set_enabled(self, job: Job, svc: JobService) -> None:
        return None

    async def run_now(self, job: Job, svc: JobService) -> dict[str, Any]:
        return await svc.execute(job, trigger="manual")

    async def runs(self, job: Job, svc: JobService, limit: int) -> list[dict[str, Any]]:
        return svc.store.runs(job.id, limit)


class JobService:
    def __init__(self, ctx: Any, root: Path, tick_s: float = 15.0):
        self.ctx = ctx
        self.store = JobStore(root)
        self.backends: dict[str, Any] = {}
        self.tick_s = tick_s
        self._next: dict[str, datetime] = {}
        self._running: set[str] = set()
        self._monitors: dict[str, RunMonitor] = {}
        self._task: asyncio.Task[Any] | None = None
        self._tasks: set[asyncio.Task[Any]] = set()
        self.register_backend(LocalBackend())

    # -- backends ---------------------------------------------------------------------------------------
    def register_backend(self, backend: Any) -> Any:
        from tsharness.kernel.effects import Disposer

        self.backends[backend.id] = backend
        return Disposer(lambda: self.backends.pop(backend.id, None), label=f"job-backend:{backend.id}")

    def backend(self, target: str) -> Any:
        if target not in self.backends:
            raise HarnessError(f"unknown job target {target!r} (available: {', '.join(sorted(self.backends))})", code="UNKNOWN_TARGET")
        return self.backends[target]

    def targets(self) -> list[dict[str, Any]]:
        return [{"id": b.id, "label": b.label, "description": b.description, "options": b.options()} for b in self.backends.values()]

    # -- jobs -------------------------------------------------------------------------------------------
    def list(self) -> list[Job]:
        return sorted(self.store.jobs.values(), key=lambda j: j.created)

    def get(self, job_id: str) -> Job:
        if job_id not in self.store.jobs:
            raise HarnessError(f"unknown job {job_id!r}", code="UNKNOWN_JOB")
        return self.store.jobs[job_id]

    def new_id(self, name: str) -> str:
        base = ID_RE.sub("_", name.lower()).strip("_")[:40] or "job"
        jid, n = base, 2
        while jid in self.store.jobs:
            jid, n = f"{base}_{n}", n + 1
        return jid

    def _validate(self, job: Job) -> list[str]:
        problems = []
        try:
            job.schedule()
        except ScheduleError as e:
            problems.append(str(e))
        a = job.action
        if a.playbook and self.ctx.has("playbooks"):
            try:
                self.ctx.playbooks.get(a.playbook)
            except HarnessError as e:
                problems.append(str(e))
        if a.tool and self.ctx.has("tools") and a.tool not in {t.name for t in self.ctx.tools.all()}:
            problems.append(f"unknown tool {a.tool!r}")
        if a.tool in {"schedule_job", "delete_job", "update_job", "run_job_now"}:
            problems.append("a job cannot manage other jobs")
        if a.agent_task and not (self.ctx.has("agents") and self.ctx.has("sessions")):
            problems.append("agent tasks need the agents plugin")
        if a.code:
            from tsharness.dataeng.sparkgen import check_code

            chk = check_code(a.code, a.language, allow_destructive=bool(job.target_options.get("allow_destructive")))
            problems += [f"code line {f['line']}: {f['message']} ({f['fix']})" for f in chk["findings"] if f["severity"] == "error"]
        try:
            problems += self.backend(job.target).check(job, self)
        except HarnessError as e:
            problems.append(str(e))
        return problems

    def describe(self, job: Job, runs: int = 0) -> dict[str, Any]:
        d = job.model_dump(mode="json")
        try:
            sch = job.schedule()
            d["when"] = sch.describe()
            d["next_runs"] = [iso(t) for t in sch.upcoming(3, anchor=datetime.fromtimestamp(job.created, UTC))] if job.enabled else []
        except ScheduleError as e:
            d["when"], d["next_runs"], d["schedule_error"] = "invalid schedule", [], str(e)
        d["what"] = job.action.describe()
        d["target_label"] = self.backends[job.target].label if job.target in self.backends else job.target
        d["running"] = job.id in self._running
        if job.id in self._monitors:
            m = self._monitors[job.id]
            d["live"] = {"run_id": m.run_id, "calls": m.n, "failed": m.failed, "last": m.last["tool"] if m.last else None, "waiting": m.waiting}
        if runs:
            d["runs"] = self.store.runs(job.id, runs)
        return d

    def plan(self, spec: JobSpec, job_id: str | None = None) -> dict[str, Any]:
        """Everything saving this job would do, with no side effects (what the agent shows before asking to save)."""
        base = self.store.jobs.get(job_id) if job_id else None
        job = Job(id=job_id or self.new_id(spec.name), **spec.model_dump(),
                  **({"created": base.created, "remote": base.remote} if base else {}))
        problems = self._validate(job)
        out: dict[str, Any] = {"job": self.describe(job), "problems": problems, "ok": not problems}
        if not problems:
            out["deploy"] = self.backend(job.target).plan(job, self)
        return out

    async def save(self, spec: JobSpec, job_id: str | None = None, actor: str = "user") -> dict[str, Any]:
        base = self.store.jobs.get(job_id) if job_id else None
        if job_id and not base:
            raise HarnessError(f"unknown job {job_id!r}", code="UNKNOWN_JOB")
        job = Job(id=job_id or self.new_id(spec.name), **spec.model_dump(), created_by=base.created_by if base else actor,
                  **({"created": base.created, "remote": base.remote, "last_run": base.last_run} if base else {}))
        problems = self._validate(job)
        if problems:
            raise HarnessError("; ".join(problems), code="BAD_JOB")
        if base and base.target != job.target and base.remote:
            await self.backend(base.target).undeploy(base, self)
            job.remote = None
        remote = await self.backend(job.target).deploy(job, self)
        if remote is not None:
            job.remote = remote
        job.updated = time.time()
        self.store.jobs[job.id] = job
        self.store.save()
        self._reschedule(job)
        self.ctx.events.emit_nowait("job/saved", {"actor": actor, "job_id": job.id, "name": job.name, "target": job.target, "new": base is None})
        return self.describe(job)

    async def set_enabled(self, job_id: str, enabled: bool, actor: str = "user") -> dict[str, Any]:
        job = self.get(job_id)
        job.enabled, job.updated = enabled, time.time()
        await self.backend(job.target).set_enabled(job, self)
        self.store.save()
        self._reschedule(job)
        self.ctx.events.emit_nowait("job/saved", {"actor": actor, "job_id": job.id, "name": job.name, "enabled": enabled})
        return self.describe(job)

    async def delete(self, job_id: str, actor: str = "user") -> dict[str, Any]:
        job = self.get(job_id)
        if job.target in self.backends:
            await self.backends[job.target].undeploy(job, self)
        del self.store.jobs[job_id]
        self.store.save()
        self.store.log_run({"job_id": job_id, "event": "job_deleted", "at": iso(now_utc()), "actor": actor})
        self._next.pop(job_id, None)
        self.ctx.events.emit_nowait("job/deleted", {"actor": actor, "job_id": job_id, "name": job.name})
        return {"deleted": job_id, "remote_removed": bool(job.remote)}

    async def run_now(self, job_id: str) -> dict[str, Any]:
        job = self.get(job_id)
        return await self.backend(job.target).run_now(job, self)

    async def runs(self, job_id: str, limit: int = 20) -> list[dict[str, Any]]:
        job = self.get(job_id)
        return await self.backend(job.target).runs(job, self, limit)

    # -- local execution --------------------------------------------------------------------------------
    async def execute(self, job: Job, trigger: str = "schedule") -> dict[str, Any]:
        """Run a job here, now, through the governed tool pipeline; log the run either way."""
        if job.id in self._running:
            entry = {"job_id": job.id, "run_id": f"skip_{uuid.uuid4().hex[:8]}", "trigger": trigger, "target": "local",
                     "started": iso(now_utc()), "finished": iso(now_utc()), "status": "skipped", "error": "the previous run is still going"}
            self.store.log_run(entry)
            return entry
        run_id = f"jr_{uuid.uuid4().hex[:10]}"
        who = f"job:{job.id}"
        entry: dict[str, Any] = {"job_id": job.id, "run_id": run_id, "trigger": trigger, "target": "local", "what": job.action.describe(),
                                 "started": iso(now_utc()), "status": "running"}
        self._running.add(job.id)
        self.store.log_run(entry)
        self.ctx.events.emit_nowait("job/started", {"actor": who, **entry, "name": job.name})
        t0 = time.time()
        a = job.action
        # every tool call made while this run is in progress (playbook steps, the agent's calls) is credited to it
        monitor = self._monitors[job.id] = RunMonitor(job.id, job.name, run_id, emit=self.ctx.events.emit_nowait)
        token = CURRENT_RUN.set(monitor)
        try:
            if a.playbook:
                out = await self.ctx.playbooks.run(a.playbook, a.params, agent=who)
                entry.update(status="ok" if out["status"] == "ok" else "failed", error=out.get("error"),
                             result={"run_id": out["run_id"], "steps": len(out.get("steps") or []), **_headline(out.get("result") or {})})
            elif a.tool:
                res = await self.ctx.tools.invoke(a.tool, a.params, agent=who)
                entry.update(status="failed" if res.is_error else "ok", error=res.summary.get("error") if res.is_error else None,
                             result=_headline(res.summary))
            elif a.code:
                res = await asyncio.to_thread(run_code_locally, a.code, self.store.root, job, run_id)
                entry.update(status="ok" if res["exit_code"] == 0 else "failed", result={k: res[k] for k in ("exit_code", "output_tail", "log")},
                             error=None if res["exit_code"] == 0 else (res.get("error") or res["output_tail"][-300:]))
            else:
                s = self.ctx.sessions.create(agent=a.agent or "copilot", title=f"Scheduled: {job.name}")
                r = await self.ctx.agents.run_turn(s, a.agent_task or "", agent=a.agent or "copilot")
                entry.update(status="failed" if r.error else "ok", error=r.error, result={"session_id": s.id, "answer": (r.text or "")[:600]})
        except Exception as e:  # noqa: BLE001 - a failing job is recorded, never fatal to the harness
            entry.update(status="failed", error=f"{type(e).__name__}: {e}")
        finally:
            CURRENT_RUN.reset(token)
            self._running.discard(job.id)
            self._monitors.pop(job.id, None)
        entry.update(finished=iso(now_utc()), seconds=round(time.time() - t0, 1), tools=monitor.brief())
        if self.ctx.has("incidents"):
            try:
                inc = await self.ctx.incidents.on_run(job, entry, monitor)
                if inc:
                    entry.update(incident_id=inc["id"], incident_severity=inc["severity"])
            except Exception as e:  # noqa: BLE001 - incident handling must never lose the run record
                entry["incident_error"] = f"{type(e).__name__}: {e}"
        self.store.log_run(entry)
        if job.id in self.store.jobs:
            job.last_run = {k: entry.get(k) for k in ("run_id", "status", "started", "finished", "seconds", "error", "trigger", "incident_id")}
            job.last_run["tools"] = {k: entry["tools"][k] for k in ("calls", "failed")}
            self.store.save()
        self.ctx.events.emit_nowait("job/finished", {"actor": who, **entry, "name": job.name})
        return entry

    def _reschedule(self, job: Job, after: datetime | None = None) -> None:
        if job.target != "local" or not job.enabled:
            self._next.pop(job.id, None)
            return
        try:
            self._next[job.id] = job.schedule().next_after(after or now_utc(), anchor=datetime.fromtimestamp(job.created, UTC))
        except ScheduleError:
            self._next.pop(job.id, None)

    def due(self, now: datetime) -> list[Job]:
        return [self.store.jobs[j] for j, t in list(self._next.items()) if j in self.store.jobs and t <= now]

    async def tick(self, now: datetime | None = None) -> list[str]:
        """Start every local job whose time has come (each in its own task); returns the job ids started."""
        now = now or now_utc()
        started = []
        for job in self.due(now):
            self._reschedule(job, after=now)
            t = asyncio.ensure_future(self.execute(job))
            self._tasks.add(t)
            t.add_done_callback(self._tasks.discard)
            started.append(job.id)
        return started

    async def _loop(self) -> None:
        while True:
            try:
                await self.tick()
            except Exception as e:  # noqa: BLE001
                self.ctx.events.emit_nowait("job/error", {"error": f"{type(e).__name__}: {e}"})
            await asyncio.sleep(self.tick_s)

    def start(self) -> None:
        for job in self.store.jobs.values():
            self._reschedule(job)
        if self._task is None:
            self._task = asyncio.ensure_future(self._loop())

    async def stop(self) -> None:
        if self._task:
            self._task.cancel()
            self._task = None
        for t in list(self._tasks):
            t.cancel()


SECRET_ENV = re.compile(r"(?i)(secret|token|password|passwd|api_?key|account_?key|credential|private)")


def run_code_locally(code: str, root: Path, job: Job, run_id: str) -> dict[str, Any]:
    """Run job code as its own Python process: isolated mode, no secrets in its environment, a timeout, output logged."""
    import os
    import subprocess
    import sys

    code_dir, log_dir = root / "code", root / "logs"
    code_dir.mkdir(exist_ok=True)
    log_dir.mkdir(exist_ok=True)
    script = code_dir / f"{job.id}.py"
    script.write_text(code)
    env = {k: v for k, v in os.environ.items() if not (k.startswith("TSH_SECRET_") or SECRET_ENV.search(k))}
    env.update({"TSH_JOB_ID": job.id, "TSH_RUN_ID": run_id, "PYTHONUNBUFFERED": "1"})
    timeout = int(job.target_options.get("timeout_minutes") or 30) * 60
    log = log_dir / f"{run_id}.log"
    try:
        p = subprocess.run([sys.executable, "-I", str(script)], cwd=str(code_dir), env=env, capture_output=True, text=True, timeout=timeout)
        out, rc, err = (p.stdout or "") + (p.stderr or ""), p.returncode, None
    except subprocess.TimeoutExpired as e:
        raw = (e.stdout or b"") + (e.stderr or b"")
        out = raw.decode(errors="replace") if isinstance(raw, bytes) else str(raw)
        rc, err = -9, f"stopped after {timeout // 60} min (timeout_minutes)"
    log.write_text(out)
    return {"exit_code": rc, "output_tail": out[-2000:], "log": str(log), "error": err}


def _headline(summary: dict[str, Any]) -> dict[str, Any]:
    """The scalar headline numbers of a result (what a run list can show), never whole tables."""
    out: dict[str, Any] = {}
    for k, v in summary.items():
        if isinstance(v, (int, float, bool)) or (isinstance(v, str) and len(v) <= 200):
            out[k] = v
        if len(out) >= 12:
            break
    return out
