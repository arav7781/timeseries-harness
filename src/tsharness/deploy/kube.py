"""Install the harness on a Kubernetes cluster with its Helm chart: the engine behind Settings → Deploy.

It drives the user's own ``kubectl`` and ``helm`` against a context from their kubeconfig, with the access that
context already has. Commands are argument lists (never a shell), every name is checked before it reaches a command,
the kubeconfig's credentials are never read or returned, and a Secret is only ever counted, never read. Nothing
installs without an explicit call to :meth:`Installer.start`; the UI asks for confirmation first.
"""

from __future__ import annotations

import json
import os
import re
import shutil
import subprocess
import threading
import time
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal

import yaml
from pydantic import BaseModel, Field, field_validator

CHART_DIR = Path(__file__).parent / "helm" / "timeseries-harness"
CHART_NAME = "timeseries-harness"
_DNS = re.compile(r"^[a-z0-9]([-a-z0-9]*[a-z0-9])?$")
_IMAGE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._\-/:@]*$")
_HOST = re.compile(r"^[A-Za-z0-9]([A-Za-z0-9\-.]*[A-Za-z0-9])?$")

SIZES: dict[str, dict[str, Any]] = {
    "small": {"label": "Small", "detail": "0.25 CPU · 2 GiB", "requests": {"cpu": "250m", "memory": "512Mi"}, "limits": {"memory": "2Gi"}},
    "medium": {"label": "Medium", "detail": "0.5 CPU · 4 GiB", "requests": {"cpu": "500m", "memory": "1Gi"}, "limits": {"memory": "4Gi"}},
    "large": {"label": "Large", "detail": "2 CPU · 12 GiB", "requests": {"cpu": "2", "memory": "4Gi"}, "limits": {"memory": "12Gi"}},
}
CHECKS: list[tuple[str, str]] = [
    ("tools", "kubectl and helm on this machine"),
    ("cluster", "Cluster reachable"),
    ("nodes", "Nodes ready"),
    ("access", "Permission to install"),
    ("namespace", "Namespace"),
    ("storage", "Storage for plans and artifacts"),
    ("secret", "Credentials"),
    ("release", "Release"),
]
FAILED_REASONS = {"CrashLoopBackOff", "ImagePullBackOff", "ErrImagePull", "InvalidImageName", "CreateContainerConfigError",
                  "CreateContainerError", "RunContainerError"}


def _version() -> str:
    try:
        return str(yaml.safe_load((CHART_DIR / "Chart.yaml").read_text())["appVersion"])
    except Exception:  # noqa: BLE001
        return "0.1.0"


class DeployForm(BaseModel):
    """What Settings → Deploy sends: where to install, and the few choices that matter."""

    context: str = Field(min_length=1, max_length=253)
    namespace: str = "supply-chain"
    release: str = "tsh"
    image: str = Field(default_factory=lambda: f"timeseries-harness:{_version()}")
    pull_policy: Literal["IfNotPresent", "Always", "Never"] = "IfNotPresent"
    size: Literal["small", "medium", "large"] = "medium"
    storage_gi: int = Field(default=10, ge=1, le=2048)
    storage_class: str = ""
    existing_secret: str = ""
    expose: Literal["cluster", "ingress"] = "cluster"
    host: str = ""
    ingress_class: str = ""

    @field_validator("namespace", "release")
    @classmethod
    def _dns_label(cls, v: str) -> str:
        v = v.strip()
        if not v or len(v) > 53 or not _DNS.match(v):
            raise ValueError("use lowercase letters, digits and '-' (at most 53, starting and ending with a letter or digit)")
        return v

    @field_validator("existing_secret", "storage_class", "ingress_class")
    @classmethod
    def _opt_name(cls, v: str) -> str:
        v = v.strip()
        if v and (len(v) > 253 or not re.match(r"^[a-z0-9]([-a-z0-9.]*[a-z0-9])?$", v)):
            raise ValueError("use lowercase letters, digits, '-' and '.'")
        return v

    @field_validator("image")
    @classmethod
    def _image(cls, v: str) -> str:
        v = v.strip()
        if not _IMAGE.match(v) or len(v) > 255:
            raise ValueError("an image reference such as registry.example.com/timeseries-harness:0.1.0")
        return v

    @field_validator("host")
    @classmethod
    def _host(cls, v: str) -> str:
        v = v.strip().lower()
        if v and (len(v) > 253 or not _HOST.match(v)):
            raise ValueError("a host name such as tsh.example.internal")
        return v

    def image_parts(self) -> tuple[str, str]:
        """``repo[:tag]`` → (repo, tag); a digest stays in the repository part."""
        ref = self.image
        if "@" in ref:
            return ref, ""
        slash = ref.rfind("/")
        colon = ref.rfind(":")
        return (ref[:colon], ref[colon + 1:]) if colon > slash else (ref, "")

    @property
    def fullname(self) -> str:
        """The name the chart gives its Deployment and Service (see _helpers.tpl)."""
        return self.release if CHART_NAME in self.release else f"{self.release}-{CHART_NAME}"[:63].rstrip("-")


def values_for(form: DeployForm) -> dict[str, Any]:
    repo, tag = form.image_parts()
    size = SIZES[form.size]
    v: dict[str, Any] = {
        "image": {"repository": repo, "tag": tag, "pullPolicy": form.pull_policy},
        "resources": {"requests": dict(size["requests"]), "limits": dict(size["limits"])},
        "persistence": {"enabled": True, "size": f"{form.storage_gi}Gi", "storageClass": form.storage_class},
        "existingSecret": form.existing_secret,
        "ingress": {"enabled": form.expose == "ingress", "host": form.host or "tsh.example.internal", "className": form.ingress_class},
    }
    return v


def values_yaml(form: DeployForm) -> str:
    head = (f"# TimeSeries Harness on {form.context}, namespace {form.namespace} (written by Settings → Deploy)\n"
            f"#   helm upgrade --install {form.release} ./{CHART_NAME} -n {form.namespace} --create-namespace -f {form.release}-values.yaml\n")
    return head + yaml.safe_dump(values_for(form), sort_keys=False, default_flow_style=False)


def helm_args(form: DeployForm, values_file: str | Path, chart: str | Path = CHART_DIR) -> list[str]:
    return ["helm", "upgrade", "--install", form.release, str(chart), "--namespace", form.namespace, "--create-namespace",
            "--kube-context", form.context, "--values", str(values_file)]


def helm_command(form: DeployForm) -> str:
    """The same command for a person to read or paste (chart and values file named, not their local paths)."""
    return " ".join(helm_args(form, f"{form.release}-values.yaml", f"./{CHART_NAME}"))


@dataclass
class Cmd:
    code: int
    out: str
    err: str

    @property
    def ok(self) -> bool:
        return self.code == 0


Runner = Callable[[list[str], float], Cmd]


def run_cmd(args: list[str], timeout: float = 30.0) -> Cmd:
    try:
        p = subprocess.run(args, capture_output=True, text=True, timeout=timeout, env={**os.environ, "HELM_NO_PLUGINS": "1"})
        return Cmd(p.returncode, p.stdout, p.stderr)
    except FileNotFoundError:
        return Cmd(127, "", f"{args[0]}: not found")
    except subprocess.TimeoutExpired:
        return Cmd(124, "", f"{' '.join(args[:3])}… timed out after {timeout:.0f}s")


def _first_line(s: str) -> str:
    s = (s or "").strip()
    s = re.sub(r"^(Error|error):\s*", "", s)
    return s.splitlines()[0][:300] if s else ""


class Kube:
    """kubectl / helm against one kubeconfig, through an injectable runner (tests pass a fake)."""

    def __init__(self, runner: Runner | None = None, which: Callable[[str], str | None] | None = None) -> None:
        self.run = runner or run_cmd
        self.which = which or shutil.which

    # ---------------------------------------------------------------------------------------------- machine
    def tools(self) -> dict[str, Any]:
        out: dict[str, Any] = {}
        for name, args in (("kubectl", ["kubectl", "version", "--client", "-o", "json"]), ("helm", ["helm", "version", "--short"]),
                           ("docker", ["docker", "version", "--format", "{{.Client.Version}}"])):
            if not self.which(name):
                out[name] = {"found": False}
                continue
            r = self.run(args, 15)
            ver = ""
            if r.ok and name == "kubectl":
                try:
                    ver = json.loads(r.out)["clientVersion"]["gitVersion"]
                except Exception:  # noqa: BLE001
                    ver = ""
            elif r.ok:
                ver = r.out.strip().split("+")[0]
            out[name] = {"found": True, "version": ver}
        return out

    def contexts(self) -> dict[str, Any]:
        """Context names from the kubeconfig (never its users, tokens or certificates)."""
        if not self.which("kubectl"):
            return {"contexts": [], "current": "", "error": "kubectl is not installed on this machine"}
        r = self.run(["kubectl", "config", "view", "-o", "json"], 15)
        if not r.ok:
            return {"contexts": [], "current": "", "error": _first_line(r.err)}
        try:
            cfg = json.loads(r.out or "{}")
        except json.JSONDecodeError:
            return {"contexts": [], "current": "", "error": "could not read the kubeconfig"}
        cur = cfg.get("current-context") or ""
        ctxs = [{"name": c.get("name", ""), "cluster": (c.get("context") or {}).get("cluster", ""),
                 "namespace": (c.get("context") or {}).get("namespace", ""), "current": c.get("name") == cur}
                for c in cfg.get("contexts") or [] if c.get("name")]
        return {"contexts": ctxs, "current": cur}

    def known_context(self, name: str) -> bool:
        return any(c["name"] == name for c in self.contexts()["contexts"])

    def k(self, form: DeployForm | str, *args: str, timeout: float = 30.0) -> Cmd:
        ctx = form if isinstance(form, str) else form.context
        return self.run(["kubectl", "--context", ctx, *args], timeout)

    # ---------------------------------------------------------------------------------------------- checks
    def check(self, name: str, form: DeployForm) -> dict[str, Any]:
        label = dict(CHECKS).get(name)
        if label is None:
            raise KeyError(name)
        t0 = time.monotonic()
        try:
            status, detail = getattr(self, f"_check_{name}")(form)
        except Exception as e:  # noqa: BLE001 - shown on the check row
            status, detail = "fail", str(e)[:300]
        return {"id": name, "label": label, "status": status, "detail": detail, "ms": round((time.monotonic() - t0) * 1000)}

    def _check_tools(self, form: DeployForm) -> tuple[str, str]:
        t = self.tools()
        missing = [n for n in ("kubectl", "helm") if not t[n]["found"]]
        if missing:
            return "fail", f"Install {' and '.join(missing)} on this machine, then check again."
        return "ok", f"kubectl {t['kubectl']['version']} · helm {t['helm']['version']}"

    def _check_cluster(self, form: DeployForm) -> tuple[str, str]:
        if not self.known_context(form.context):
            return "fail", f"There is no context named {form.context} in your kubeconfig."
        r = self.k(form, "version", "-o", "json", timeout=20)
        try:
            server = json.loads(r.out)["serverVersion"]["gitVersion"]
        except Exception:  # noqa: BLE001
            return "fail", _first_line(r.err) or "the API server did not answer"
        return "ok", f"Kubernetes {server} on {form.context}"

    def _check_nodes(self, form: DeployForm) -> tuple[str, str]:
        r = self.k(form, "get", "nodes", "-o", "json", timeout=20)
        if not r.ok:
            return "warn", _first_line(r.err) or "could not list nodes (the install can still work)"
        items = json.loads(r.out).get("items", [])
        ready = [n for n in items if any(c.get("type") == "Ready" and c.get("status") == "True" for c in n["status"].get("conditions", []))]
        if not ready:
            return "fail", f"0 of {len(items)} nodes are ready"
        cap = ready[0]["status"].get("capacity", {})
        arch = ready[0]["status"].get("nodeInfo", {}).get("architecture", "")
        mem = cap.get("memory", "")
        mem_gi = f"{int(mem[:-2]) / 1024 / 1024:.0f} GiB" if mem.endswith("Ki") and mem[:-2].isdigit() else mem
        return "ok", f"{len(ready)} of {len(items)} ready · {arch} · {cap.get('cpu', '?')} CPU · {mem_gi}"

    def _check_access(self, form: DeployForm) -> tuple[str, str]:
        want = [("create", "deployments"), ("create", "services"), ("create", "persistentvolumeclaims"), ("create", "configmaps")]
        if self.k(form, "get", "namespace", form.namespace, "-o", "name").code != 0:
            want.insert(0, ("create", "namespaces"))
        missing = []
        for verb, res in want:
            ns = [] if res == "namespaces" else ["-n", form.namespace]
            r = self.k(form, "auth", "can-i", verb, res, *ns, timeout=15)
            if r.out.strip() != "yes":
                missing.append(res)
        if missing:
            return "fail", f"Your access on {form.context} cannot create: {', '.join(missing)}. Ask a cluster admin for a Role that can."
        return "ok", "Can create the deployment, service, volume and config" + (" and the namespace" if ("create", "namespaces") in want else "")

    def _check_namespace(self, form: DeployForm) -> tuple[str, str]:
        r = self.k(form, "get", "namespace", form.namespace, "-o", "json")
        if r.ok:
            return "ok", f"{form.namespace} exists"
        if "NotFound" in r.err or "not found" in r.err:
            return "ok", f"{form.namespace} will be created"
        return "fail", _first_line(r.err)

    def _check_storage(self, form: DeployForm) -> tuple[str, str]:
        r = self.k(form, "get", "storageclass", "-o", "json")
        if not r.ok:
            return "warn", _first_line(r.err) or "could not list storage classes"
        items = json.loads(r.out).get("items", [])
        names = {s["metadata"]["name"]: s for s in items}
        if form.storage_class:
            if form.storage_class not in names:
                return "fail", f"No StorageClass named {form.storage_class}. Available: {', '.join(names) or 'none'}"
            s = names[form.storage_class]
            return "ok", f"{form.storage_gi} GiB on {form.storage_class} ({s.get('provisioner', '')})"
        default = [s for s in items if (s["metadata"].get("annotations") or {}).get("storageclass.kubernetes.io/is-default-class") == "true"]
        if not default:
            return "fail", "The cluster has no default StorageClass: pick one under Storage."
        return "ok", f"{form.storage_gi} GiB on {default[0]['metadata']['name']} (default, {default[0].get('provisioner', '')})"

    def _check_secret(self, form: DeployForm) -> tuple[str, str]:
        if not form.existing_secret:
            return "ok", "None set: add model keys later in Models"
        # count the keys only: the values never leave the cluster
        r = self.k(form, "get", "secret", form.existing_secret, "-n", form.namespace, "-o", "go-template={{len .data}}")
        if r.ok:
            n = r.out.strip()
            return "ok", f"{form.existing_secret}: {n} key{'s' if n != '1' else ''}, read inside the cluster only"
        if "NotFound" in r.err or "not found" in r.err:
            return "fail", f"No Secret {form.existing_secret} in {form.namespace}. Create it there first (kubectl create secret generic …)."
        return "fail", _first_line(r.err)

    def _check_release(self, form: DeployForm) -> tuple[str, str]:
        r = self.run(["helm", "status", form.release, "-n", form.namespace, "--kube-context", form.context, "-o", "json"], 20)
        if not r.ok:
            if "not found" in r.err:
                return "ok", f"New install: {form.release} in {form.namespace}"
            return "warn", _first_line(r.err)
        s = json.loads(r.out)
        chart = (s.get("chart") or {}).get("metadata", {}).get("name", "")
        if chart and chart != CHART_NAME:
            return "fail", f"{form.release} in {form.namespace} is another chart ({chart}). Pick another release name."
        return "ok", f"Upgrade: {form.release} is at revision {s.get('version')} ({(s.get('info') or {}).get('status', '')})"

    # ---------------------------------------------------------------------------------------------- state
    def pods(self, form: DeployForm) -> list[dict[str, Any]]:
        r = self.k(form, "get", "pods", "-n", form.namespace, "-l", f"app.kubernetes.io/instance={form.release}", "-o", "json")
        if not r.ok:
            return []
        out = []
        for p in json.loads(r.out).get("items", []):
            if (p["metadata"].get("annotations") or {}).get("helm.sh/hook"):
                continue  # the `helm test` pod
            st = p.get("status", {})
            cs = (st.get("containerStatuses") or [{}])[0]
            state = cs.get("state") or {}
            reason = (state.get("waiting") or {}).get("reason") or (state.get("terminated") or {}).get("reason") or ""
            if not reason:
                reason = "Running" if "running" in state else st.get("phase", "Pending")
            sched = next((c for c in st.get("conditions", []) if c.get("type") == "PodScheduled"), {})
            if reason == "Pending" and sched.get("status") == "False":
                reason = sched.get("reason") or "Unschedulable"
            out.append({"name": p["metadata"]["name"], "phase": st.get("phase", ""), "status": reason, "ready": bool(cs.get("ready")),
                        "restarts": cs.get("restartCount", 0), "node": p["spec"].get("nodeName", ""), "image": cs.get("image") or p["spec"]["containers"][0]["image"],
                        "message": ((state.get("waiting") or {}).get("message") or sched.get("message") or "")[:300],
                        "started": st.get("startTime", "")})
        return out

    def events(self, form: DeployForm, pod: str) -> list[dict[str, Any]]:
        r = self.k(form, "get", "events", "-n", form.namespace, "--field-selector", f"involvedObject.name={pod}", "-o", "json")
        if not r.ok:
            return []
        ev = json.loads(r.out).get("items", [])
        ev.sort(key=lambda e: e.get("lastTimestamp") or e.get("eventTime") or e["metadata"].get("creationTimestamp") or "")
        return [{"reason": e.get("reason", ""), "message": (e.get("message") or "")[:240], "type": e.get("type", ""),
                 "count": e.get("count") or 1} for e in ev]

    def health(self, form: DeployForm) -> dict[str, Any]:
        """GET /api/health of the installed harness through the API server's service proxy (no port-forward)."""
        path = f"/api/v1/namespaces/{form.namespace}/services/http:{form.fullname}:http/proxy/api/health"
        r = self.k(form, "get", "--raw", path, timeout=20)
        if not r.ok:
            return {"ok": False, "error": _first_line(r.err)}
        try:
            return {"ok": bool(json.loads(r.out).get("ok")), "body": json.loads(r.out)}
        except json.JSONDecodeError:
            return {"ok": False, "error": r.out[:200]}

    def releases(self, context: str) -> list[dict[str, Any]]:
        r = self.run(["helm", "list", "--all-namespaces", "--kube-context", context, "-o", "json"], 20)
        if not r.ok:
            return []
        out = []
        for x in json.loads(r.out or "[]"):
            if not str(x.get("chart", "")).startswith(CHART_NAME + "-"):
                continue
            f = DeployForm(context=context, namespace=x["namespace"], release=x["name"])
            pods = self.pods(f)
            out.append({"release": x["name"], "namespace": x["namespace"], "context": context, "revision": x.get("revision"),
                        "status": x.get("status"), "chart": x.get("chart"), "app_version": x.get("app_version"),
                        "updated": str(x.get("updated", ""))[:19], "pods": len(pods), "ready": sum(1 for p in pods if p["ready"])})
        return out

    def uninstall(self, context: str, namespace: str, release: str) -> Cmd:
        f = DeployForm(context=context, namespace=namespace, release=release)  # validates the names
        return self.run(["helm", "uninstall", f.release, "-n", f.namespace, "--kube-context", f.context], 120)


class Installer:
    """One install at a time per release: write the values, run helm, then follow the pod until the harness answers."""

    def __init__(self, kube: Kube, state_dir: Path, audit: Callable[[str, str, dict[str, Any]], None] | None = None,
                 poll: float = 1.0, timeout: float = 600.0) -> None:
        self.kube, self.dir, self.audit = kube, state_dir, audit
        self.poll, self.timeout = poll, timeout
        self.jobs: dict[str, dict[str, Any]] = {}
        self._lock = threading.Lock()

    def get(self, jid: str) -> dict[str, Any] | None:
        j = self.jobs.get(jid)
        if j is None:
            return None
        with self._lock:
            return json.loads(json.dumps({k: v for k, v in j.items() if not k.startswith("_")}, default=str))

    def start(self, form: DeployForm) -> str:
        for j in self.jobs.values():
            f = j["form"]
            if not j["done"] and (f["context"], f["namespace"], f["release"]) == (form.context, form.namespace, form.release):
                return str(j["id"])
        jid = uuid.uuid4().hex[:10]
        steps = [{"id": "values", "label": "Write values.yaml", "status": "wait", "detail": ""},
                 {"id": "helm", "label": "helm upgrade --install", "status": "wait", "detail": ""},
                 {"id": "pod", "label": "Start the harness pod", "status": "wait", "detail": ""},
                 {"id": "health", "label": "Health check through the cluster", "status": "wait", "detail": ""}]
        self.jobs[jid] = {"id": jid, "form": form.model_dump(), "command": helm_command(form), "steps": steps, "pods": [], "events": [],
                          "started": time.time(), "ended": None, "done": False, "ok": None, "error": "", "access": {}}
        threading.Thread(target=self._run, args=(jid, form), name=f"deploy-{jid}", daemon=True).start()
        return jid

    # ------------------------------------------------------------------------------------------------
    def _step(self, jid: str, sid: str, status: str, detail: str = "") -> None:
        with self._lock:
            for s in self.jobs[jid]["steps"]:
                if s["id"] == sid:
                    s["status"] = status
                    if detail:
                        s["detail"] = detail
                    if status == "run" and "t0" not in s:
                        s["t0"] = time.time()
                    elif status in ("ok", "fail") and "t0" in s:
                        s["secs"] = round(time.time() - s["t0"], 1)

    def _finish(self, jid: str, ok: bool, error: str = "") -> None:
        with self._lock:
            j = self.jobs[jid]
            j.update(done=True, ok=ok, error=error, ended=time.time())
        if self.audit:
            f = self.jobs[jid]["form"]
            self.audit("deploy.install", f"{f['context']}/{f['namespace']}/{f['release']}",
                       {"ok": ok, "image": f["image"], "error": error[:300], "secs": round(time.time() - self.jobs[jid]["started"], 1)})

    def _run(self, jid: str, form: DeployForm) -> None:
        try:
            self._install(jid, form)
        except Exception as e:  # noqa: BLE001 - reported on the job
            for s in self.jobs[jid]["steps"]:
                if s["status"] == "run":
                    self._step(jid, s["id"], "fail", str(e)[:300])
            self._finish(jid, False, str(e)[:500])

    def _install(self, jid: str, form: DeployForm) -> None:
        k = self.kube
        self._step(jid, "values", "run")
        self.dir.mkdir(parents=True, exist_ok=True)
        vf = self.dir / f"{form.context.replace('/', '_')}--{form.namespace}--{form.release}-values.yaml"
        vf.write_text(values_yaml(form))
        self._step(jid, "values", "ok", f"{form.size} · {form.storage_gi} GiB · {form.image}")

        self._step(jid, "helm", "run", helm_command(form))
        r = k.run(helm_args(form, vf), 180)
        if not r.ok:
            msg = _first_line(r.err) or "helm failed"
            self._step(jid, "helm", "fail", msg)
            return self._finish(jid, False, msg)
        rev = re.search(r"REVISION:\s*(\d+)", r.out)
        self._step(jid, "helm", "ok", f"release {form.release} · revision {rev.group(1) if rev else '?'} · namespace {form.namespace}")

        self._step(jid, "pod", "run", "Scheduling…")
        t_end = time.monotonic() + self.timeout
        seen_ready = False
        while time.monotonic() < t_end:
            pods = k.pods(form)
            evs = k.events(form, pods[0]["name"]) if pods else []
            with self._lock:
                self.jobs[jid]["pods"], self.jobs[jid]["events"] = pods, evs[-8:]
            cur = [p for p in pods if p["phase"] != "Succeeded"]
            bad = next((p for p in cur if p["status"] in FAILED_REASONS), None)
            if bad:
                msg = f"{bad['name']}: {bad['status']}" + (f" ({bad['message']})" if bad["message"] else "")
                self._step(jid, "pod", "fail", msg)
                return self._finish(jid, False, msg)
            if cur:
                p = cur[0]
                self._step(jid, "pod", "run", f"{p['name']} · {p['status']}" + (" · ready" if p["ready"] else ""))
                if all(x["ready"] for x in cur):
                    seen_ready = True
                    self._step(jid, "pod", "ok", f"{p['name']} · Running · ready 1/1 on {p['node'] or 'a node'}")
                    break
            time.sleep(self.poll)
        if not seen_ready:
            self._step(jid, "pod", "fail", "not ready in time")
            return self._finish(jid, False, f"the pod was not ready within {self.timeout:.0f}s")

        self._step(jid, "health", "run", f"GET /api/health via svc/{form.fullname}")
        h: dict[str, Any] = {}
        for _ in range(10):
            h = k.health(form)
            if h.get("ok"):
                break
            time.sleep(self.poll)
        if not h.get("ok"):
            self._step(jid, "health", "fail", h.get("error") or "no answer")
            return self._finish(jid, False, h.get("error") or "the health check did not pass")
        self._step(jid, "health", "ok", f"svc/{form.fullname} answered {json.dumps(h.get('body', {}), separators=(',', ':'))}")
        access = {"port_forward": f"kubectl --context {form.context} -n {form.namespace} port-forward svc/{form.fullname} 8765:8765",
                  "url": f"http://{form.host}" if form.expose == "ingress" and form.host else "http://localhost:8765",
                  "test": f"helm test {form.release} -n {form.namespace} --kube-context {form.context}"}
        with self._lock:
            self.jobs[jid]["access"] = access
        self._finish(jid, True)
