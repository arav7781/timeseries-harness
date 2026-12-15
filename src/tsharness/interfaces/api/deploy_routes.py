"""REST for Settings → Deploy: install the harness on a Kubernetes cluster with its Helm chart.

The checks and the install run this machine's kubectl and helm against a kubeconfig context the user picks, with that
context's own access (see :mod:`tsharness.deploy.kube`). Installing and uninstalling are explicit user actions: each
needs ``"confirm": true`` in its body (the UI asks first), and each is written to the audit log. A harness running
inside a container does not offer installs."""

from __future__ import annotations

import asyncio
import os
from typing import Any

from fastapi import Body, FastAPI, HTTPException
from fastapi.responses import PlainTextResponse

from tsharness.deploy.kube import (
    CHART_DIR,
    CHECKS,
    SIZES,
    DeployForm,
    Installer,
    Kube,
    _version,
    helm_command,
    values_yaml,
)


def register_deploy_routes(app: FastAPI, h: Any, ok: Any) -> None:
    ctx = h.ctx
    kube = Kube()

    def audit(action: str, target: str, details: dict[str, Any]) -> None:
        if ctx.has("governance"):
            ctx.governance.audit.append("ui", action, target, details)

    installer = Installer(kube, h.home / "deploy", audit=audit)
    in_container = os.environ.get("TSH_IN_CONTAINER") == "1"

    def form_of(body: dict[str, Any]) -> DeployForm:
        try:
            return DeployForm.model_validate(body.get("form") or body)
        except Exception as e:  # noqa: BLE001 - pydantic detail for the form
            errs = getattr(e, "errors", lambda: [])()
            msg = "; ".join(f"{'.'.join(str(x) for x in er.get('loc', []))}: {er.get('msg', '')}" for er in errs) or str(e)
            raise HTTPException(422, msg[:600]) from e

    def allowed() -> None:
        if in_container:
            raise HTTPException(409, "This harness runs inside a container. Install from the harness on your workstation.")

    @app.get("/api/deploy")
    async def deploy_info() -> Any:
        tools, contexts = await asyncio.gather(asyncio.to_thread(kube.tools), asyncio.to_thread(kube.contexts))
        cur = contexts.get("current") or ""
        return ok({"tools": tools, "contexts": contexts, "allowed": not in_container,
                   "chart": {"name": CHART_DIR.name, "version": _version()},
                   "defaults": DeployForm(context=cur or "-").model_dump() | {"context": cur},
                   "sizes": {k: {"label": v["label"], "detail": v["detail"]} for k, v in SIZES.items()},
                   "checks": [{"id": i, "label": label} for i, label in CHECKS]})

    @app.post("/api/deploy/render")
    def deploy_render(body: dict[str, Any] = Body(...)) -> Any:
        f = form_of(body)
        return ok({"values_yaml": values_yaml(f), "command": helm_command(f), "fullname": f.fullname})

    @app.post("/api/deploy/check/{name}")
    async def deploy_check(name: str, body: dict[str, Any] = Body(...)) -> Any:
        allowed()
        f = form_of(body)
        if name not in dict(CHECKS):
            raise HTTPException(404, f"no check named {name}")
        return ok(await asyncio.to_thread(kube.check, name, f))

    @app.post("/api/deploy/install")
    def deploy_install(body: dict[str, Any] = Body(...)) -> Any:
        allowed()
        if body.get("confirm") is not True:
            raise HTTPException(400, "confirm the install first")
        f = form_of(body)
        if not kube.known_context(f.context):
            raise HTTPException(422, f"no context named {f.context} in the kubeconfig")
        return ok({"id": installer.start(f)})

    @app.get("/api/deploy/installs/{jid}")
    def deploy_job(jid: str) -> Any:
        j = installer.get(jid)
        if j is None:
            raise HTTPException(404, "no such install")
        return ok(j)

    @app.get("/api/deploy/releases")
    async def deploy_releases(context: str = "") -> Any:
        allowed()
        if not context or not await asyncio.to_thread(kube.known_context, context):
            return ok({"releases": []})
        return ok({"releases": await asyncio.to_thread(kube.releases, context)})

    @app.post("/api/deploy/uninstall")
    def deploy_uninstall(body: dict[str, Any] = Body(...)) -> Any:
        allowed()
        if body.get("confirm") is not True:
            raise HTTPException(400, "confirm the uninstall first")
        f = form_of(body)
        if not kube.known_context(f.context):
            raise HTTPException(422, f"no context named {f.context} in the kubeconfig")
        r = kube.uninstall(f.context, f.namespace, f.release)
        audit("deploy.uninstall", f"{f.context}/{f.namespace}/{f.release}", {"ok": r.ok, "error": r.err[:300]})
        if not r.ok:
            raise HTTPException(502, (r.err or "helm uninstall failed").strip()[:400])
        return ok({"ok": True, "kept": "The workspace volume (plans, artifacts, audit log) is kept; delete its PVC to remove it."})

    @app.post("/api/deploy/values.yaml", response_class=PlainTextResponse)
    def deploy_values_file(body: dict[str, Any] = Body(...)) -> Any:
        return PlainTextResponse(values_yaml(form_of(body)), media_type="application/x-yaml")
