"""Job run monitoring and incidents.

While a job runs, every tool call it makes (directly, inside a playbook, or through the agent for an agent task) is
recorded by a :class:`RunMonitor` bound to the run's async context (:data:`CURRENT_RUN`). When the run fails, or any
tool call in it fails, :class:`IncidentService` opens an incident: what failed, the error and a hint, the full tool
timeline and the run, as a report (Markdown and HTML) that sinks receive (Azure DevOps work items, webhooks for Slack /
Teams, or any plugin's own ``register_sink``).

The same failure again (same job, tool and error code) updates the open incident instead of opening another one, and
the job's next clean run resolves it, so a job failing every 15 minutes is one incident, not hundreds."""

from __future__ import annotations

import asyncio
import contextvars
import html
import json
import logging
import re
import threading
import time
import uuid
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Protocol

from tsharness.kernel.config import SECRETS
from tsharness.kernel.effects import Disposer
from tsharness.kernel.errors import HarnessError

log = logging.getLogger(__name__)

SEVERITY = {"low": 1, "medium": 2, "high": 3}
ACTIVE = ("open", "acknowledged")
MAX_CALLS = 200
# an absolute local path with 3+ segments (not the path part of a URL): shortened in titles, kept in the report
_LOCAL_PATH = re.compile(r"(?<![:\w/\\])(?:[A-Za-z]:)?(?:[\\/][^\\/\s\"']+){3,}[\\/]?")


def headline(text: str | None, limit: int = 140) -> str:
    """First line of an error, fit for a title, a ticket or a chat message: local paths shortened, cut at a word."""
    line = (text or "").strip().splitlines()[0] if (text or "").strip() else ""
    line = _LOCAL_PATH.sub(lambda m: "…/" + "/".join([p for p in re.split(r"[\\/]", m.group(0)) if p][-2:]), line)
    if len(line) <= limit:
        return line
    cut = line[:limit].rsplit(" ", 1)[0] if " " in line[:limit] else line[:limit]
    return cut.rstrip(" ,;:(\"'") + "…"


def now_iso() -> str:
    return datetime.now(UTC).isoformat(timespec="seconds")


class RunMonitor:
    """The tool calls of one job run, in order (thread-safe: sync tools finish in worker threads)."""

    def __init__(self, job_id: str, job_name: str, run_id: str, emit: Any = None) -> None:
        self.job_id, self.job_name, self.run_id = job_id, job_name, run_id
        self.calls: list[dict[str, Any]] = []
        self.n = self.failed = 0
        self.last: dict[str, Any] | None = None
        self.waiting: dict[str, Any] | None = None  # an approval the run is blocked on, if any
        self._emit = emit
        self._lock = threading.Lock()

    def on_tool(self, call: Any, result: Any, run: Any, seconds: float) -> None:
        summ = result.summary or {}
        rec: dict[str, Any] = {"at": now_iso(), "tool": call.name, "ok": not result.is_error, "seconds": round(float(seconds), 2),
                               "agent": getattr(run, "agent", None), "args": SECRETS.redact(str(call.arguments or ""))[:400]}
        if result.is_error:
            msg = summ.get("message") or summ.get("details") or summ.get("detail") or ""
            rec["error"] = {"code": str(summ.get("error") or "ERROR"), "message": SECRETS.redact(msg if isinstance(msg, str) else json.dumps(msg, default=str))[:1500]}
        with self._lock:
            self.n += 1
            rec["n"] = self.n
            if not rec["ok"]:
                self.failed += 1
            if len(self.calls) < MAX_CALLS or not rec["ok"]:
                self.calls.append(rec)
            self.last = rec
            if self.waiting and self.waiting.get("tool") == call.name:
                self.waiting = None
        if self._emit:
            self._emit("job/progress", {"job_id": self.job_id, "name": self.job_name, "run_id": self.run_id, "tool": call.name, "ok": rec["ok"],
                                        "seconds": rec["seconds"], "calls": self.n, "failed": self.failed,
                                        "error": rec.get("error", {}).get("code"), "waiting": self.waiting})

    def on_approval(self, req: Any) -> None:
        """The run is blocked until someone approves ``req`` (a write or external tool): say so on the job."""
        w = {"approval_id": getattr(req, "id", None), "tool": getattr(req, "tool", None), "risk": str(getattr(req, "risk", "") or ""),
             "since": now_iso()}
        with self._lock:
            self.waiting = w
        if self._emit:
            self._emit("job/progress", {"job_id": self.job_id, "name": self.job_name, "run_id": self.run_id, "tool": w["tool"], "ok": None,
                                        "calls": self.n, "failed": self.failed, "waiting": w})

    def brief(self) -> dict[str, Any]:
        """What a run log line keeps: counts, the failing tools and a compact timeline."""
        with self._lock:
            calls = list(self.calls)
        return {"calls": self.n, "failed": self.failed, "failed_tools": sorted({c["tool"] for c in calls if not c["ok"]}),
                "last": self.last["tool"] if self.last else None,
                "timeline": [{"tool": c["tool"], "ok": c["ok"], "seconds": c["seconds"], **({"error": c["error"]["code"]} if not c["ok"] else {})}
                             for c in calls[-40:]]}


CURRENT_RUN: contextvars.ContextVar[RunMonitor | None] = contextvars.ContextVar("tsh_job_run", default=None)


def on_tool_result(call: Any, result: Any, run: Any, seconds: float) -> None:
    """``tool/result`` listener: credit the call to the job run whose context it ran in, if any."""
    m = CURRENT_RUN.get()
    if m is not None:
        m.on_tool(call, result, run, seconds)


def on_approval_requested(req: Any) -> None:
    """``approval/requested`` listener: mark the job run that asked as waiting for that approval."""
    m = CURRENT_RUN.get()
    if m is not None:
        m.on_approval(req)


HINTS: list[tuple[tuple[str, ...], str]] = [
    (("MISSING_EXTRA", "not installed", "ModuleNotFoundError", "MISSING_DRIVER"),
     "A driver is missing on the machine that runs the job: install the package the error names, then run the job again."),
    (("APPROVAL", "approval", "denied by policy"),
     "The job called a tool that needs approval and nobody was there to approve it: allow it for this job in the approval policy, or schedule a read-only step."),
    (("TIMEOUT", "timed out", "timeout"), "A step ran out of time: check that the source is reachable, or raise the job's timeout_minutes."),
    (("INVALID_ARGUMENTS", "validation error"), "A tool rejected its arguments: fix the job's parameters (Schedules → Edit)."),
    (("UNKNOWN_TOOL",), "The job calls a tool that is not loaded: switch its plugin on in Plugins, or change the job."),
    (("RATE_LIMIT", "429", "rate limit"), "A provider rate-limited the run: spread the schedule out or raise the quota."),
    (("401", "403", "Unauthorized", "Forbidden", "AuthenticationFailed", "credential", "AUTH"),
     "Credentials were rejected or have expired: re-enter them in Data connections or Models."),
    (("UNKNOWN_CONNECTION", "unknown connection", "no connection", "NOT_FOUND", "does not exist", "No such file"),
     "Something the job reads is missing (a connection, table or file): check Data connections and the job's parameters."),
    (("CONNECTION", "could not resolve", "getaddrinfo", "Connection refused", "unreachable"),
     "A service could not be reached: check the host, VPN or firewall, and the service's status."),
]


def hint_for(*texts: str | None) -> str:
    blob = " ".join(t for t in texts if t)
    low = blob.lower()
    for keys, hint in HINTS:
        if any(k.lower() in low for k in keys):
            return hint
    return "Open the failing step below: its error says what went wrong. Run the job again from Schedules once it is fixed."


class IncidentSink(Protocol):
    """Where incidents go. ``open`` returns ``{"ref", "url"}``; ``update`` adds a note to what ``open`` created."""

    id: str
    label: str
    min_severity: str

    def configured(self) -> bool: ...
    async def open(self, inc: dict[str, Any], report_md: str, report_html: str) -> dict[str, Any]: ...
    async def update(self, inc: dict[str, Any], delivery: dict[str, Any], note: str) -> None: ...
    async def test(self) -> dict[str, Any]: ...


# ------------------------------------------------------------------------------------------------------ report
def _sections(inc: dict[str, Any]) -> list[tuple[Any, ...]]:
    run = inc.get("run") or {}
    out: list[tuple[Any, ...]] = [
        ("kv", [("Severity", inc["severity"]), ("Status", inc["status"]), ("Job", f"{inc['job_name']} ({inc['job_id']})"), ("Runs", inc.get("what") or ""),
                ("Where", inc.get("target") or "local"), ("First seen", inc["opened"]), ("Last seen", inc["last_seen"]),
                ("Occurrences", str(inc["occurrences"]))]),
        ("h", "What failed"),
    ]
    fails = inc.get("failed_calls") or []
    if fails:
        out.append(("list", [f"`{c['tool']}` → {c['error']['code']}: {c['error']['message'][:400]}" for c in fails[:8]]))
    if inc.get("error") and not fails:
        out.append(("p", f"The run failed: {inc['error'][:800]}"))
    elif inc.get("error"):
        out.append(("p", f"Run error: {inc['error'][:600]}"))
    out += [("h", "What to do"), ("p", inc.get("hint") or "")]
    out += [("h", "Run"), ("kv", [("Run id", run.get("run_id", "")), ("Trigger", run.get("trigger", "")), ("Started", run.get("started", "")),
                                  ("Finished", run.get("finished", "")), ("Seconds", str(run.get("seconds", ""))), ("Status", run.get("status", ""))])]
    stats = inc.get("tool_stats") or {}
    tl = inc.get("timeline") or []
    out.append(("h", f"Tool calls ({stats.get('calls', len(tl))}, {stats.get('failed', 0)} failed)"))
    if tl:
        out.append(("table", ["#", "tool", "result", "seconds", "detail"],
                    [[str(c.get("n", i + 1)), c["tool"], "ok" if c["ok"] else "FAILED", str(c["seconds"]),
                      (f"{c['error']['code']}: {c['error']['message'][:160]}" if not c["ok"] else (c.get("args") or "")[:120])] for i, c in enumerate(tl[:80])]))
    else:
        out.append(("p", "The run made no tool calls (job code runs as its own process: see its log)."))
    where = []
    if inc.get("session_id"):
        where.append(f"Agent conversation: session {inc['session_id']} (open it in the harness sidebar)")
    if inc.get("log"):
        where.append(f"Job log: {inc['log']}")
    if inc.get("runs"):
        where.append(f"Runs involved: {', '.join(inc['runs'][-10:])}")
    if where:
        out += [("h", "Where to look"), ("list", where)]
    hist = inc.get("history") or []
    if hist:
        out += [("h", "History"), ("list", [f"{h['at']} · {h['event']}" + (f" by {h['by']}" if h.get("by") else "") + (f": {h['note']}" if h.get("note") else "")
                                            for h in hist[-20:]])]
    dl = inc.get("deliveries") or []
    if dl:
        out += [("h", "Sent to"), ("list", [f"{d['label']}: {d.get('ref') or d['status']}" + (f" ({d['url']})" if d.get("url") else "") + (f" · {d['error']}" if d.get("error") else "")
                                            for d in dl])]
    return out


def report_md(inc: dict[str, Any]) -> str:
    lines = [f"# {inc['title']}", "", f"Incident `{inc['id']}` opened by the TimeSeries Harness job monitor.", ""]
    for s in _sections(inc):
        if s[0] == "h":
            lines += ["", f"## {s[1]}", ""]
        elif s[0] == "p":
            lines += [s[1], ""]
        elif s[0] == "kv":
            lines += [f"- **{k}:** {v}" for k, v in s[1]] + [""]
        elif s[0] == "list":
            lines += [f"- {x}" for x in s[1]] + [""]
        elif s[0] == "table":
            lines += ["| " + " | ".join(s[1]) + " |", "|" + "---|" * len(s[1])]
            lines += ["| " + " | ".join(str(c).replace("|", "/").replace("\n", " ") for c in row) + " |" for row in s[2]] + [""]
    return "\n".join(lines).strip() + "\n"


def report_html(inc: dict[str, Any]) -> str:
    e = html.escape
    parts = [f"<p><b>{e(inc['title'])}</b><br>Incident <code>{e(inc['id'])}</code> opened by the TimeSeries Harness job monitor.</p>"]
    for s in _sections(inc):
        if s[0] == "h":
            parts.append(f"<h3>{e(s[1])}</h3>")
        elif s[0] == "p":
            parts.append(f"<p>{e(s[1])}</p>")
        elif s[0] == "kv":
            parts.append("<ul>" + "".join(f"<li><b>{e(k)}:</b> {e(str(v))}</li>" for k, v in s[1]) + "</ul>")
        elif s[0] == "list":
            parts.append("<ul>" + "".join(f"<li>{e(x).replace('`', '')}</li>" for x in s[1]) + "</ul>")
        elif s[0] == "table":
            head = "".join(f"<th>{e(h)}</th>" for h in s[1])
            body = "".join("<tr>" + "".join(f"<td>{e(str(c))}</td>" for c in row) + "</tr>" for row in s[2])
            parts.append(f"<table border='1' cellpadding='4' cellspacing='0'><tr>{head}</tr>{body}</table>")
    return "".join(parts)


# ------------------------------------------------------------------------------------------------------ service
class IncidentService:
    """Open, update, resolve and deliver incidents; persisted as ``<root>/incidents.json``."""

    def __init__(self, ctx: Any, root: Path, *, open_on: str = "any_tool_error", auto_resolve: bool = True,
                 send_timeout_s: float = 30.0) -> None:
        self.ctx, self.root = ctx, root
        self.root.mkdir(parents=True, exist_ok=True)
        self.path = root / "incidents.json"
        self.open_on, self.auto_resolve, self.send_timeout_s = open_on, auto_resolve, send_timeout_s
        self.sinks: dict[str, Any] = {}
        self._lock = threading.Lock()
        self.items: dict[str, dict[str, Any]] = {}
        if self.path.exists():
            try:
                self.items = {i["id"]: i for i in json.loads(self.path.read_text())}
            except Exception as e:  # noqa: BLE001 - a corrupt file must not stop the harness
                bad = self.path.with_suffix(f".corrupt-{int(time.time())}.json")
                self.path.rename(bad)
                log.warning("incidents.json could not be read (%s); moved to %s", e, bad.name)

    def save(self) -> None:
        with self._lock:
            tmp = self.path.with_suffix(".tmp")
            tmp.write_text(json.dumps(list(self.items.values()), indent=1, default=str))
            tmp.replace(self.path)

    # -- sinks ------------------------------------------------------------------------------------------
    def register_sink(self, sink: Any) -> Disposer:
        self.sinks[sink.id] = sink
        return Disposer(lambda: self.sinks.pop(sink.id, None), label=f"incident-sink:{sink.id}")

    def sinks_info(self) -> list[dict[str, Any]]:
        return [{"id": s.id, "label": s.label, "configured": bool(s.configured()), "min_severity": s.min_severity,
                 "description": getattr(s, "description", "")} for s in self.sinks.values()]

    async def test_sink(self, sink_id: str) -> dict[str, Any]:
        s = self._sink(sink_id)
        if not s.configured():
            return {"ok": False, "error": f"{s.label} is not set up yet", "hint": f"Fill in its settings in Plugins → {s.id} → Settings."}
        try:
            return await asyncio.wait_for(s.test(), self.send_timeout_s)
        except Exception as e:  # noqa: BLE001
            return {"ok": False, "error": SECRETS.redact(f"{type(e).__name__}: {e}")[:600]}

    def _sink(self, sink_id: str) -> Any:
        if sink_id not in self.sinks:
            raise HarnessError(f"no incident sink {sink_id!r} (active: {', '.join(self.sinks) or 'none'})", code="UNKNOWN_SINK")
        return self.sinks[sink_id]

    # -- queries ----------------------------------------------------------------------------------------
    def list(self, status: str | None = None, job_id: str | None = None, limit: int = 100) -> list[dict[str, Any]]:
        items = [i for i in self.items.values() if (status is None or (i["status"] in ACTIVE if status == "active" else i["status"] == status))
                 and (job_id is None or i["job_id"] == job_id)]
        return sorted(items, key=lambda i: i["last_seen"], reverse=True)[:limit]

    def get(self, iid: str) -> dict[str, Any]:
        if iid not in self.items:
            raise HarnessError(f"unknown incident {iid!r}", code="UNKNOWN_INCIDENT")
        return self.items[iid]

    def brief(self, inc: dict[str, Any]) -> dict[str, Any]:
        keep = ("id", "title", "severity", "status", "job_id", "job_name", "opened", "last_seen", "occurrences", "hint")
        return {**{k: inc.get(k) for k in keep}, "failed_tools": sorted({c["tool"] for c in inc.get("failed_calls") or []}),
                "deliveries": [{k: d.get(k) for k in ("sink", "label", "status", "ref", "url")} for d in inc.get("deliveries") or []]}

    # -- lifecycle ----------------------------------------------------------------------------------------
    async def on_run(self, job: Any, entry: dict[str, Any], monitor: RunMonitor) -> dict[str, Any] | None:
        """Called by the scheduler when a local run ends. Opens, updates or resolves the job's incident."""
        fails = [c for c in monitor.calls if not c["ok"]]
        run_failed = entry.get("status") == "failed"
        if not run_failed and not fails:
            if self.auto_resolve:
                for inc in self.list(status="active", job_id=job.id):
                    await self.set_status(inc["id"], "resolved", by="harness", note=f"the next run ({entry['run_id']}) succeeded")
            return None
        if not run_failed and self.open_on == "run_failed":
            return None
        first = fails[0] if fails else None
        code = first["error"]["code"] if first else "RUN_FAILED"
        key = f"{job.id}|{first['tool'] if first else '-'}|{code}"
        severity = "high" if run_failed else "medium"
        run = {k: entry.get(k) for k in ("run_id", "trigger", "started", "finished", "seconds", "status")}
        result = entry.get("result") or {}
        existing = next((i for i in self.list(status="active", job_id=job.id) if i["key"] == key), None)
        if existing:
            existing.update(last_seen=now_iso(), occurrences=existing["occurrences"] + 1, run=run, timeline=monitor.calls[:MAX_CALLS],
                            tool_stats={"calls": monitor.n, "failed": monitor.failed}, failed_calls=fails[:10], error=entry.get("error"))
            if SEVERITY[severity] > SEVERITY[existing["severity"]]:
                existing["severity"] = severity
            existing["runs"] = (existing.get("runs") or [])[-49:] + [entry["run_id"]]
            note = f"happened again in run {entry['run_id']} ({existing['occurrences']} times so far)"
            existing["history"].append({"at": now_iso(), "event": "repeated", "note": note})
            self.save()
            self.ctx.events.emit_nowait("incident/updated", {**self.brief(existing), "change": "repeated"})
            await self._notify(existing, note, kind="repeat")
            return existing
        if first:
            msg = headline(first["error"]["message"]) or code
            title = (f"{job.name} failed at {first['tool']}: {msg}" if run_failed
                     else f"{job.name}: {first['tool']} failed ({code})" + (f" and {len(fails) - 1} more call(s)" if len(fails) > 1 else ""))
        else:
            title = f"{job.name} failed: {headline(entry.get('error')) or 'no error message'}"
        inc = {"id": f"inc_{uuid.uuid4().hex[:8]}", "key": key, "title": SECRETS.redact(title), "severity": severity, "status": "open",
               "job_id": job.id, "job_name": job.name, "target": getattr(job, "target", "local"), "what": job.action.describe(),
               "opened": now_iso(), "last_seen": now_iso(), "occurrences": 1, "runs": [entry["run_id"]], "run": run,
               "error": SECRETS.redact(entry.get("error") or "") or None, "failed_calls": fails[:10], "timeline": monitor.calls[:MAX_CALLS],
               "tool_stats": {"calls": monitor.n, "failed": monitor.failed},
               "hint": hint_for(code, first["error"]["message"] if first else None, entry.get("error")),
               "session_id": result.get("session_id"), "log": result.get("log"),
               "history": [{"at": now_iso(), "event": "opened", "by": "harness", "note": f"run {entry['run_id']} ({entry.get('trigger')})"}],
               "deliveries": []}
        self.items[inc["id"]] = inc
        self.save()
        self.ctx.events.emit_nowait("incident/opened", self.brief(inc))
        await self._deliver(inc)
        return inc

    async def set_status(self, iid: str, status: str, by: str = "user", note: str | None = None) -> dict[str, Any]:
        if status not in ("open", "acknowledged", "resolved"):
            raise HarnessError("status must be open, acknowledged or resolved", code="BAD_STATUS")
        inc = self.get(iid)
        if inc["status"] == status:
            return inc
        inc["status"] = status
        inc["history"].append({"at": now_iso(), "event": status, "by": by, **({"note": note} if note else {})})
        if status == "resolved":
            inc["resolved"] = now_iso()
        self.save()
        self.ctx.events.emit_nowait("incident/updated", {**self.brief(inc), "change": status})
        await self._notify(inc, f"{status} by {by}" + (f": {note}" if note else ""), kind=status)
        return inc

    async def resend(self, iid: str, sink_id: str) -> dict[str, Any]:
        inc = self.get(iid)
        await self._deliver(inc, only=sink_id, force=True)
        return inc

    async def _deliver(self, inc: dict[str, Any], only: str | None = None, force: bool = False) -> None:
        for s in list(self.sinks.values()):
            if only and s.id != only:
                continue
            if not force and SEVERITY[inc["severity"]] < SEVERITY.get(s.min_severity, 2):
                continue
            done = next((d for d in inc["deliveries"] if d["sink"] == s.id and d["status"] == "sent"), None)
            if done and not force:
                continue
            d: dict[str, Any] = {"sink": s.id, "label": s.label, "at": now_iso()}
            if not s.configured():
                d.update(status="skipped", error="not set up (Plugins → Settings)")
            else:
                try:
                    out = await asyncio.wait_for(s.open(inc, report_md(inc), report_html(inc)), self.send_timeout_s)
                    d.update(status="sent", ref=out.get("ref"), url=out.get("url"), id=out.get("id"))
                except Exception as e:  # noqa: BLE001 - a sink failing must not lose the incident
                    d.update(status="failed", error=SECRETS.redact(f"{type(e).__name__}: {e}")[:500])
            inc["deliveries"] = [x for x in inc["deliveries"] if x["sink"] != s.id] + [d]
        self.save()

    async def _notify(self, inc: dict[str, Any], note: str, kind: str) -> None:
        for d in inc.get("deliveries") or []:
            s = self.sinks.get(d["sink"])
            if not s or d.get("status") != "sent" or (kind == "repeat" and not getattr(s, "comment_on_repeat", True)):
                continue
            try:
                await asyncio.wait_for(s.update(inc, d, note), self.send_timeout_s)
            except Exception as e:  # noqa: BLE001
                inc["history"].append({"at": now_iso(), "event": "sink-error", "note": SECRETS.redact(f"{s.label}: {type(e).__name__}: {e}")[:300]})
        self.save()
