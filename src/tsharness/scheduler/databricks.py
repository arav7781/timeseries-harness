"""Databricks Jobs backend: a scheduled job becomes a Databricks Job that runs the harness on Databricks compute.

On deploy the harness:

1. builds its own wheel and uploads it to a Unity Catalog volume (or uses a wheel / pip spec you give it);
2. uploads a small entry script to the workspace (``/Workspace/Shared/tsharness/tsh_job_<id>.py``) that loads the
   harness with only the connections the job uses and runs the playbook or tool;
3. creates (or updates) the Databricks Job with a Quartz schedule in the job's timezone, on serverless compute, an
   existing cluster or a new job cluster; tagged ``tsharness`` so it is easy to find.

Secret values never leave this machine in the job definition: connection secrets are referenced as environment
variables (``TSH_SECRET_<CONN>__<FIELD>``) that the entry script reads from a Databricks secret scope you name.
Runs are unattended, so write / external steps are refused unless the job allows them (``approve_writes``); you
approve the schedule itself when it is saved.
"""

from __future__ import annotations

import asyncio
import base64
import contextlib
import io
import json
import re
import shutil
import subprocess
import sys
import tempfile
from collections.abc import Callable
from importlib import metadata
from pathlib import Path
from typing import Any

from tsharness.kernel.errors import HarnessError
from tsharness.scheduler.cron import ScheduleError
from tsharness.scheduler.service import Job, JobService, iso, now_utc

SECRET_KEY = re.compile(r"(token|secret|password|passwd|account_key|sas_token|credential|private_key|api_key)", re.I)
CONN_REF = re.compile(r"connector:([a-z][a-z0-9_]*)")
COMPUTE = ("serverless", "existing_cluster", "new_cluster")


def _opt(key: str, label: str, **kw: Any) -> dict[str, Any]:
    return {"key": key, "label": label, **kw}


OPTIONS = [
    _opt("connection", "Databricks connection", required=True, kind="connection:databricks",
         help="A Databricks connection from Data & plugins: its workspace and credentials deploy and run the job."),
    _opt("compute", "Compute", kind="select", default="serverless",
         options=[["serverless", "Serverless jobs compute"], ["existing_cluster", "An existing cluster"], ["new_cluster", "A new job cluster per run"]]),
    _opt("cluster_id", "Cluster ID", when={"compute": "existing_cluster"}, placeholder="0123-456789-abcde123"),
    _opt("spark_version", "Databricks runtime", when={"compute": "new_cluster"}, default="15.4.x-scala2.12"),
    _opt("node_type_id", "Node type", when={"compute": "new_cluster"}, placeholder="Standard_D4ds_v5 / m6i.xlarge"),
    _opt("num_workers", "Workers (0 = single node)", when={"compute": "new_cluster"}, default=0, kind="number"),
    _opt("wheel", "Harness package", required=True, placeholder="/Volumes/main/planning/tsh",
         help="A Unity Catalog volume folder: the harness wheel is built and uploaded there on deploy. Or a .whl path / pip spec already reachable from Databricks."),
    _opt("secret_scope", "Secret scope", placeholder="tsh",
         help="Databricks secret scope holding the connection secrets the job needs (keys are listed in the preview)."),
    _opt("home", "Results folder", placeholder="/Volumes/main/planning/tsh/home",
         help="Where runs keep their artifacts and plan (a volume). Empty: a temporary folder per run."),
    _opt("approve_writes", "Allow write steps", kind="bool", default=False,
         help="Unattended runs refuse write / external steps (publishing, write-back, sending) unless this is on."),
    _opt("workspace_dir", "Workspace folder", default="/Shared/tsharness", advanced=True),
    _opt("timeout_minutes", "Timeout (minutes)", default=120, kind="number", advanced=True),
    _opt("notify", "Email on failure", placeholder="planner@company.com", advanced=True),
]


def build_project_wheel(out_dir: Path) -> Path:
    """Build this harness as a wheel (uv if present, else pip) and return its path."""
    import tsharness

    root = Path(tsharness.__file__).resolve().parents[2]
    if not (root / "pyproject.toml").exists():
        raise HarnessError("cannot find the harness source (pyproject.toml) to build a wheel; give a .whl path or pip spec instead",
                           code="NO_SOURCE")
    out_dir.mkdir(parents=True, exist_ok=True)
    uv = shutil.which("uv")
    cmd = [uv, "build", "--wheel", "--out-dir", str(out_dir), str(root)] if uv else [sys.executable, "-m", "pip", "wheel", "--no-deps", "-w", str(out_dir), str(root)]
    done = subprocess.run(cmd, capture_output=True, text=True, timeout=600, check=False)  # noqa: S603 - fixed argv, no shell
    if done.returncode != 0:
        raise HarnessError(f"building the harness wheel failed: {(done.stderr or done.stdout)[-600:]}", code="WHEEL_BUILD")
    wheels = sorted(out_dir.glob("tsharness-*.whl"), key=lambda p: p.stat().st_mtime)
    if not wheels:
        raise HarnessError("the wheel build produced no tsharness-*.whl", code="WHEEL_BUILD")
    return wheels[-1]


def _version() -> str:
    try:
        return metadata.version("tsharness")
    except metadata.PackageNotFoundError:
        return "0.0.0"


def _is_missing(e: Exception) -> bool:
    return type(e).__name__ in ("NotFound", "ResourceDoesNotExist") or "does not exist" in str(e).lower() or "not found" in str(e).lower()


ENTRY = '''# Generated by TimeSeries Harness for the scheduled job "{name}" ({id}).
# Change the job in the harness (Data & plugins > Schedules, or ask the agent) and save: it is redeployed.
import asyncio, json, os, sys, tempfile

JOB = json.loads({payload!r})


def _load_secrets():
    """Connection secrets come from the Databricks secret scope, never from this file."""
    if not JOB["secret_env"]:
        return
    try:
        from databricks.sdk.runtime import dbutils
    except Exception:
        from pyspark.dbutils import DBUtils
        from pyspark.sql import SparkSession
        dbutils = DBUtils(SparkSession.builder.getOrCreate())
    for key in JOB["secret_env"]:
        if not os.environ.get(key):
            os.environ[key] = dbutils.secrets.get(JOB["secret_scope"], key)


def main():
    _load_secrets()
    project = tempfile.mkdtemp(prefix="tsh_project_")
    with open(os.path.join(project, "tsh.yaml"), "w") as f:
        json.dump(JOB["project"], f)  # YAML is a superset of JSON
    home = JOB.get("home") or tempfile.mkdtemp(prefix="tsh_home_")
    from tsharness.kernel.harness import Harness

    h = Harness.load(project, home=home, ui_settings=False, strict=False,
                     patches=[{{"id": "core.tools", "config": {{"policy": {{"mode": JOB["approvals"]}}}}}}])

    async def go():
        await h.start()
        a, who = JOB["action"], "job:" + JOB["id"]
        try:
            if a.get("playbook"):
                out = await h.ctx.playbooks.run(a["playbook"], a.get("params") or {{}}, agent=who)
                return out["status"] == "ok", out
            res = await h.ctx.tools.invoke(a["tool"], a.get("params") or {{}}, agent=who)
            return not res.is_error, {{"summary": res.summary, "is_error": res.is_error}}
        finally:
            await h.ctx.events.drain()
            await h.stop()

    ok, out = asyncio.run(go())
    print(json.dumps({{"job": JOB["id"], "ok": ok, "result": out}}, default=str)[:50000])
    if not ok:
        sys.exit(1)


main()
'''


SQL_ENTRY = '''# Generated by TimeSeries Harness for the scheduled job "{name}" ({id}): SQL statements run in order with spark.sql.
from pyspark.sql import SparkSession

spark = SparkSession.builder.getOrCreate()
STATEMENTS = {statements!r}
for i, stmt in enumerate(STATEMENTS, 1):
    print(f"[{{i}}/{{len(STATEMENTS)}}] {{stmt[:200]}}")
    df = spark.sql(stmt)
    if df.columns:
        df.show(20, truncate=False)
'''


def split_sql(text: str) -> list[str]:
    """Split SQL on top-level semicolons (not inside quotes or comments)."""
    out, cur, q, i = [], [], None, 0
    while i < len(text):
        c = text[i]
        if q:
            cur.append(c)
            if c == q:
                q = None
        elif c in ("'", '"', "`"):
            q = c
            cur.append(c)
        elif text.startswith("--", i):
            j = text.find("\n", i)
            i = len(text) if j < 0 else j
            continue
        elif c == ";":
            out.append("".join(cur).strip())
            cur = []
        else:
            cur.append(c)
        i += 1
    out.append("".join(cur).strip())
    return [x for x in out if x]


class DatabricksJobsBackend:
    id = "databricks"
    label = "Databricks Jobs"
    description = "Deploys the job to your Databricks workspace (serverless or a cluster) with a Databricks schedule; runs keep going when this harness is off."

    def __init__(self, client_factory: Callable[[Any], Any] | None = None, wheel_builder: Callable[[Path], Path] | None = None,
                 workdir: Path | None = None):
        self.client_factory = client_factory
        self.wheel_builder = wheel_builder or build_project_wheel
        self.workdir = workdir

    # -- describing -------------------------------------------------------------------------------------
    def options(self) -> list[dict[str, Any]]:
        return OPTIONS

    def _o(self, job: Job) -> dict[str, Any]:
        o = {x["key"]: x.get("default") for x in OPTIONS}
        o.update({k: v for k, v in (job.target_options or {}).items() if v not in (None, "")})
        o["workspace_dir"] = "/" + str(o.get("workspace_dir") or "/Shared/tsharness").removeprefix("/Workspace").strip("/")
        return o

    def _connector(self, job: Job, svc: JobService) -> Any:
        name = self._o(job).get("connection")
        if not name:
            raise HarnessError("choose the Databricks connection that deploys this job (target_options.connection)", code="BAD_JOB")
        conn = svc.ctx.connectors.get(name)
        if getattr(conn, "kind", None) != "databricks":
            raise HarnessError(f"connection {name!r} is {getattr(conn, 'kind', '?')}, not Databricks", code="BAD_JOB")
        return conn

    def _connections_used(self, job: Job) -> list[str]:
        names = set(CONN_REF.findall(json.dumps(job.action.params)))
        names.update(self._o(job).get("connections") or [])
        return sorted(names)

    def _project(self, job: Job, svc: JobService) -> tuple[dict[str, Any], list[str]]:
        """The tsh.yaml the job runs with: only the connections it uses, secrets as env references."""
        from tsharness.interfaces.settings import env_var

        conns, secret_env = {}, []
        for name in self._connections_used(job):
            cfg = svc.ctx.connectors.config_of(name)
            if cfg is None:
                raise HarnessError(f"the job uses connection {name!r}, which is not configured", code="BAD_JOB")
            out = {}
            for k, v in cfg.items():
                if k.startswith("local_") or v in (None, ""):
                    continue
                if SECRET_KEY.search(k) and isinstance(v, str):
                    var = env_var(name, k)
                    out[k] = f"${{env:{var}}}"
                    secret_env.append(var)
                else:
                    out[k] = v
            conns[name] = out
        project: dict[str, Any] = {"profile": "default"}
        if conns:
            project["patch"] = [{"id": "connectors", "if_exists": True, "config": {"connections": conns}}]
        return project, secret_env

    def _dependency(self, job: Job, wheel_name: str | None = None) -> str:
        w = str(self._o(job).get("wheel") or "")
        if w.startswith("/Volumes/") and not w.endswith(".whl"):
            return f"{w.rstrip('/')}/{wheel_name or f'tsharness-{_version()}-py3-none-any.whl'}"
        return w

    @staticmethod
    def _is_code(job: Job) -> bool:
        return bool(job.action.code)

    def _script(self, job: Job, svc: JobService) -> tuple[str, list[str]]:
        a = job.action
        if a.code:
            if a.language == "sql":
                return SQL_ENTRY.format(name=job.name.replace('"', "'"), id=job.id, statements=split_sql(a.code)), []
            head = f"# Scheduled by TimeSeries Harness as \"{job.name}\" ({job.id}). Edit the job in the harness and save to redeploy.\n"
            return head + a.code, []
        o = self._o(job)
        project, secret_env = self._project(job, svc)
        payload = json.dumps({"id": job.id, "name": job.name, "action": job.action.model_dump(exclude_none=True), "project": project,
                              "secret_env": secret_env, "secret_scope": o.get("secret_scope"), "home": o.get("home"),
                              "approvals": "auto_approve" if o.get("approve_writes") else "auto_deny"}, sort_keys=True)
        return ENTRY.format(name=job.name.replace('"', "'"), id=job.id, payload=payload), secret_env

    def _settings(self, job: Job, dep: str | None) -> dict[str, Any]:
        o = self._o(job)
        sch = job.schedule()
        script_path = f"/Workspace{o['workspace_dir']}/tsh_job_{job.id}.py"
        libs = [] if not dep else [{"whl": dep} if dep.endswith(".whl") else {"pypi": {"package": dep}}]
        task: dict[str, Any] = {"task_key": f"tsh_{job.id}"[:100], "description": job.action.describe()[:1000],
                                "spark_python_task": {"python_file": script_path, "source": "WORKSPACE"},
                                "timeout_seconds": int(o.get("timeout_minutes") or 120) * 60, "max_retries": 0}
        settings: dict[str, Any] = {
            "name": f"[tsh] {job.name}", "description": job.description or f"TimeSeries Harness scheduled job {job.id}: {job.action.describe()}",
            "tags": {"tsharness": "scheduled-job", "tsh_job_id": job.id}, "max_concurrent_runs": 1,
            "schedule": {"quartz_cron_expression": sch.to_quartz(), "timezone_id": sch.tz_name, "pause_status": "UNPAUSED" if job.enabled else "PAUSED"},
            "tasks": [task],
        }
        compute = o.get("compute") or "serverless"
        if compute == "serverless":
            task["environment_key"] = "tsh"
            settings["environments"] = [{"environment_key": "tsh", "spec": {"client": "2", "dependencies": [dep] if dep else []}}]
        elif compute == "existing_cluster":
            task["existing_cluster_id"] = o.get("cluster_id")
            if libs:
                task["libraries"] = libs
        else:
            workers = int(o.get("num_workers") or 0)
            cluster: dict[str, Any] = {"spark_version": o.get("spark_version"), "node_type_id": o.get("node_type_id"), "num_workers": workers,
                                       "data_security_mode": "SINGLE_USER"}
            if workers == 0:
                cluster["spark_conf"] = {"spark.databricks.cluster.profile": "singleNode", "spark.master": "local[*]"}
                cluster["custom_tags"] = {"ResourceClass": "SingleNode"}
            task["new_cluster"] = cluster
            if libs:
                task["libraries"] = libs
        if o.get("notify"):
            settings["email_notifications"] = {"on_failure": [x.strip() for x in str(o["notify"]).split(",") if x.strip()]}
        return settings

    def check(self, job: Job, svc: JobService) -> list[str]:
        o, problems = self._o(job), []
        if job.action.agent_task:
            problems.append("agent requests run in this harness (target 'local'); on Databricks schedule a playbook or a tool")
        try:
            self._connector(job, svc)
        except HarnessError as e:
            problems.append(str(e))
        if not o.get("wheel") and not self._is_code(job):
            problems.append("set the harness package: a /Volumes/... folder to upload the wheel to, a .whl path or a pip spec")
        if o.get("compute") not in COMPUTE:
            problems.append(f"compute must be one of {', '.join(COMPUTE)}")
        if o.get("compute") == "existing_cluster" and not o.get("cluster_id"):
            problems.append("give the cluster_id of the existing cluster")
        if o.get("compute") == "new_cluster" and not o.get("node_type_id"):
            problems.append("give the node_type_id for the new job cluster")
        try:
            job.schedule().to_quartz()
        except ScheduleError as e:
            problems.append(str(e))
        try:
            _, secret_env = self._project(job, svc)
            if secret_env and not o.get("secret_scope"):
                problems.append(f"the job's connections need secrets on Databricks ({', '.join(secret_env)}): name a secret_scope that holds them")
        except HarnessError as e:
            problems.append(str(e))
        return problems

    def plan(self, job: Job, svc: JobService) -> dict[str, Any]:
        o = self._o(job)
        conn = self._connector(job, svc)
        script, secret_env = self._script(job, svc)
        wheel = str(o.get("wheel") or "")
        code = self._is_code(job)
        return {
            "runs_in": f"Databricks workspace {conn.host} ({o.get('compute')})",
            "workspace": conn.host,
            "job_settings": self._settings(job, None if code else self._dependency(job)),
            "entry_script": {"path": f"/Workspace{o['workspace_dir']}/tsh_job_{job.id}.py", "text": script},
            "package": "none: the job is its own code (Spark on Databricks)" if code else
                       ("build this harness as a wheel and upload it to " + wheel) if wheel.startswith("/Volumes/") and not wheel.endswith(".whl") else f"install {wheel}",
            "secrets": {"scope": o.get("secret_scope"), "keys": secret_env,
                        "how": [f"databricks secrets put-secret {o.get('secret_scope') or '<scope>'} {k}" for k in secret_env]},
            "approvals": "write steps allowed" if o.get("approve_writes") else "write / external steps refused (unattended)",
            "existing_job": (job.remote or {}).get("url"),
        }

    # -- talking to the workspace -----------------------------------------------------------------------
    def _client(self, conn: Any) -> Any:
        return self.client_factory(conn) if self.client_factory else conn.workspace_client()

    def _deploy_sync(self, job: Job, svc: JobService) -> dict[str, Any]:
        o = self._o(job)
        conn = self._connector(job, svc)
        w = self._client(conn)
        api = w.api_client
        wheel = str(o.get("wheel") or "")
        dep: str | None = None if self._is_code(job) else wheel
        if dep and wheel.startswith("/Volumes/") and not wheel.endswith(".whl"):
            built = self.wheel_builder(Path(tempfile.mkdtemp(prefix="tsh_wheel_")) if self.workdir is None else self.workdir)
            dep = self._dependency(job, built.name)
            with built.open("rb") as fh:
                w.files.upload(dep, io.BytesIO(fh.read()), overwrite=True)
        script, _ = self._script(job, svc)
        api.do("POST", "/api/2.0/workspace/mkdirs", body={"path": o["workspace_dir"]})
        api.do("POST", "/api/2.0/workspace/import", body={"path": f"{o['workspace_dir']}/tsh_job_{job.id}.py", "format": "AUTO", "overwrite": True,
                                                          "content": base64.b64encode(script.encode()).decode()})
        settings = self._settings(job, dep)
        job_id = (job.remote or {}).get("job_id")
        if job_id:
            try:
                api.do("POST", "/api/2.1/jobs/reset", body={"job_id": job_id, "new_settings": settings})
            except Exception as e:  # noqa: BLE001 - deleted in the workspace: create it again
                if not _is_missing(e):
                    raise
                job_id = None
        if not job_id:
            job_id = api.do("POST", "/api/2.1/jobs/create", body=settings)["job_id"]
        return {"job_id": job_id, "url": f"https://{conn.host}/jobs/{job_id}", "workspace": conn.host, "package": dep or "code job",
                "script": f"/Workspace{o['workspace_dir']}/tsh_job_{job.id}.py", "deployed_at": iso(now_utc())}

    async def deploy(self, job: Job, svc: JobService) -> dict[str, Any] | None:
        return await asyncio.to_thread(self._deploy_sync, job, svc)

    async def undeploy(self, job: Job, svc: JobService) -> None:
        r = job.remote or {}
        if not r.get("job_id"):
            return

        def go() -> None:
            api = self._client(self._connector(job, svc)).api_client
            try:
                api.do("POST", "/api/2.1/jobs/delete", body={"job_id": r["job_id"]})
            except Exception as e:  # noqa: BLE001
                if not _is_missing(e):
                    raise
            if r.get("script"):
                with contextlib.suppress(Exception):  # the script is only a leftover file
                    api.do("POST", "/api/2.0/workspace/delete", body={"path": r["script"].removeprefix("/Workspace")})

        await asyncio.to_thread(go)

    async def set_enabled(self, job: Job, svc: JobService) -> None:
        r = job.remote or {}
        if not r.get("job_id"):
            return
        sch = job.schedule()
        body = {"job_id": r["job_id"], "new_settings": {"schedule": {"quartz_cron_expression": sch.to_quartz(), "timezone_id": sch.tz_name,
                                                                       "pause_status": "UNPAUSED" if job.enabled else "PAUSED"}}}
        await asyncio.to_thread(lambda: self._client(self._connector(job, svc)).api_client.do("POST", "/api/2.1/jobs/update", body=body))

    async def run_now(self, job: Job, svc: JobService) -> dict[str, Any]:
        r = job.remote or {}
        if not r.get("job_id"):
            raise HarnessError("this job is not deployed to Databricks yet: save it first", code="NOT_DEPLOYED")

        def go() -> dict[str, Any]:
            out = self._client(self._connector(job, svc)).api_client.do("POST", "/api/2.1/jobs/run-now", body={"job_id": r["job_id"]})
            return out

        out = await asyncio.to_thread(go)
        entry = {"job_id": job.id, "run_id": f"dbx_{out['run_id']}", "remote_run_id": out["run_id"], "trigger": "manual", "target": "databricks",
                 "started": iso(now_utc()), "status": "submitted", "url": f"https://{r['workspace']}/jobs/{r['job_id']}/runs/{out['run_id']}"}
        svc.store.log_run(entry)
        svc.ctx.events.emit_nowait("job/started", {"actor": f"job:{job.id}", **entry, "name": job.name})
        return entry

    async def runs(self, job: Job, svc: JobService, limit: int) -> list[dict[str, Any]]:
        r = job.remote or {}
        if not r.get("job_id"):
            return []

        def go() -> list[dict[str, Any]]:
            out = self._client(self._connector(job, svc)).api_client.do("GET", "/api/2.1/jobs/runs/list", query={"job_id": r["job_id"], "limit": min(limit, 25)})
            rows = []
            for x in out.get("runs") or []:
                st = x.get("state") or {}
                life, result = st.get("life_cycle_state"), st.get("result_state")
                status = {"SUCCESS": "ok", "FAILED": "failed", "TIMEDOUT": "failed", "CANCELED": "canceled", "MAXIMUM_CONCURRENT_RUNS_REACHED": "skipped",
                          "EXCLUDED": "skipped", "SUCCESS_WITH_FAILURES": "failed", "UPSTREAM_FAILED": "failed"}.get(result or "")
                if status is None:
                    status = {"PENDING": "queued", "QUEUED": "queued", "RUNNING": "running", "TERMINATING": "running", "BLOCKED": "queued"}.get(life or "", (life or "unknown").lower())
                ms = lambda v: iso(v / 1000) if v else None  # noqa: E731
                rows.append({"job_id": job.id, "run_id": f"dbx_{x.get('run_id')}", "remote_run_id": x.get("run_id"), "target": "databricks",
                             "trigger": (x.get("trigger") or "").lower() or None, "status": status, "started": ms(x.get("start_time")),
                             "finished": ms(x.get("end_time")), "seconds": round((x.get("run_duration") or x.get("execution_duration") or 0) / 1000, 1) or None,
                             "error": st.get("state_message") if status == "failed" else None, "url": x.get("run_page_url")})
            return rows

        return await asyncio.to_thread(go)

