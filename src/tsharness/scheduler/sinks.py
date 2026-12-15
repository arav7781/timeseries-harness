"""Incident sinks: Azure DevOps work items and webhooks (Slack, Microsoft Teams, or any JSON endpoint).

Azure DevOps signs in with Microsoft Entra ID by default (``az login`` on a laptop, a managed identity or a service
principal in the environment, through ``azure-identity``), or with a personal access token. Work items are created
through the REST API (``POST …/_apis/wit/workitems/$Bug``); repeats, acknowledgements and recoveries become comments."""

from __future__ import annotations

import asyncio
import base64
import html
import time
from typing import Any
from urllib.parse import quote

import httpx

from tsharness.kernel.errors import HarnessError, MissingExtra

ADO_RESOURCE = "499b84ac-1321-427f-aa17-267ca6975798/.default"  # Azure DevOps' Entra ID application
ICON = {"high": "🔴", "medium": "🟠", "low": "🟡"}


def ado_org_url(org: str) -> str:
    """``contoso``, ``https://dev.azure.com/contoso`` or ``https://contoso.visualstudio.com`` -> the API base URL."""
    o = (org or "").strip().rstrip("/")
    if not o:
        return ""
    if o.startswith("http"):
        return o
    return f"https://dev.azure.com/{o}"


class AzureDevOpsSink:
    id = "azure_devops"
    label = "Azure DevOps"
    description = "Files each incident as a work item (Bug, Issue, Task…) and comments on it when it repeats or recovers."

    def __init__(self, organization: str = "", project: str = "", work_item_type: str = "Bug", area_path: str | None = None,
                 iteration_path: str | None = None, assigned_to: str | None = None, tags: list[str] | None = None, auth: str = "entra",
                 pat_token: str | None = None, min_severity: str = "medium", comment_on_repeat: bool = True,
                 extra_fields: dict[str, str] | None = None, transport: httpx.AsyncBaseTransport | None = None) -> None:
        self.org = ado_org_url(organization)
        self.project, self.type = project.strip(), (work_item_type or "Bug").strip()
        self.area_path, self.iteration_path, self.assigned_to = area_path, iteration_path, assigned_to
        self.tags = list(tags or [])
        self.auth, self.pat = auth, pat_token
        self.min_severity, self.comment_on_repeat = min_severity, comment_on_repeat
        self.extra_fields = dict(extra_fields or {})
        self.transport = transport
        self._token: tuple[str, float] | None = None
        self._cred: Any = None

    def configured(self) -> bool:
        return bool(self.org and self.project and (self.auth != "pat" or self.pat))

    # -- auth -----------------------------------------------------------------------------------------------
    def _entra_token(self) -> str:
        if self._token and self._token[1] - time.time() > 300:
            return self._token[0]
        try:
            from azure.identity import DefaultAzureCredential
        except ImportError as e:
            raise MissingExtra("azure-identity", "azure") from e
        if self._cred is None:
            self._cred = DefaultAzureCredential(exclude_interactive_browser_credential=True)
        tok = self._cred.get_token(ADO_RESOURCE)
        self._token = (tok.token, float(tok.expires_on))
        return tok.token

    async def _headers(self) -> dict[str, str]:
        if self.auth == "pat":
            if not self.pat:
                raise HarnessError("auth is pat but no pat_token is set", code="BAD_CONFIG")
            return {"Authorization": "Basic " + base64.b64encode(f":{self.pat}".encode()).decode()}
        return {"Authorization": f"Bearer {await asyncio.to_thread(self._entra_token)}"}

    async def _call(self, method: str, url: str, *, json_body: Any = None, content_type: str = "application/json") -> Any:
        headers = {**await self._headers(), "Accept": "application/json"}
        if json_body is not None:
            headers["Content-Type"] = content_type
        async with httpx.AsyncClient(timeout=20, transport=self.transport, follow_redirects=False) as c:
            r = await c.request(method, url, headers=headers, json=json_body)
        if r.status_code == 203 or (r.status_code in (301, 302) and "signin" in r.headers.get("location", "").lower()):
            raise HarnessError("Azure DevOps rejected the credentials (it answered with a sign-in page)", code="AUTH")
        if r.status_code == 401:
            raise HarnessError("Azure DevOps rejected the credentials (401)", code="AUTH")
        if r.status_code >= 400:
            try:
                msg = r.json().get("message") or r.text
            except ValueError:
                msg = r.text
            raise HarnessError(f"Azure DevOps {r.status_code}: {str(msg)[:400]}", code="NOT_FOUND" if r.status_code == 404 else "ADO_ERROR")
        return r.json() if r.content else {}

    def _proj(self) -> str:
        return f"{self.org}/{quote(self.project)}"

    # -- sink -------------------------------------------------------------------------------------------------
    async def open(self, inc: dict[str, Any], report_md: str, report_html: str) -> dict[str, Any]:
        tags = [*self.tags, f"severity-{inc['severity']}", f"job-{inc['job_id']}"]
        fields: dict[str, Any] = {"System.Title": inc["title"][:250], "System.Description": report_html, "System.Tags": "; ".join(tags)}
        if self.type.lower() == "bug":
            fields["Microsoft.VSTS.TCM.ReproSteps"] = report_html  # where Agile / Scrum / CMMI show a Bug's details
        for k, v in (("System.AreaPath", self.area_path), ("System.IterationPath", self.iteration_path), ("System.AssignedTo", self.assigned_to)):
            if v:
                fields[k] = v
        fields.update(self.extra_fields)
        url = f"{self._proj()}/_apis/wit/workitems/${quote(self.type)}?api-version=7.1"

        def patch(f: dict[str, Any]) -> list[dict[str, Any]]:
            return [{"op": "add", "path": f"/fields/{k}", "value": v} for k, v in f.items()]

        try:
            wi = await self._call("POST", url, json_body=patch(fields), content_type="application/json-patch+json")
        except HarnessError as e:
            if "ReproSteps" not in str(e):
                raise
            fields.pop("Microsoft.VSTS.TCM.ReproSteps", None)  # a custom process without Repro Steps on its Bug type
            wi = await self._call("POST", url, json_body=patch(fields), content_type="application/json-patch+json")
        link = ((wi.get("_links") or {}).get("html") or {}).get("href") or f"{self._proj()}/_workitems/edit/{wi.get('id')}"
        return {"id": wi.get("id"), "ref": f"{self.type} #{wi.get('id')}", "url": link}

    async def update(self, inc: dict[str, Any], delivery: dict[str, Any], note: str) -> None:
        if not delivery.get("id"):
            return
        text = f"<p><b>TimeSeries Harness:</b> {html.escape(note)}</p><p>{html.escape(inc['title'])} · {inc['occurrences']} occurrence(s) · status {inc['status']}</p>"
        await self._call("POST", f"{self._proj()}/_apis/wit/workItems/{int(delivery['id'])}/comments?api-version=7.1-preview.4", json_body={"text": text})

    async def test(self) -> dict[str, Any]:
        """Read-only: the project and the work item type exist and the credentials can see them (nothing is created)."""
        p = await self._call("GET", f"{self.org}/_apis/projects/{quote(self.project)}?api-version=7.1")
        try:
            await self._call("GET", f"{self._proj()}/_apis/wit/workitemtypes/{quote(self.type)}?api-version=7.1")
        except HarnessError as e:
            if "404" not in str(e):
                raise
            types = await self._call("GET", f"{self._proj()}/_apis/wit/workitemtypes?api-version=7.1")
            names = [t.get("name") for t in types.get("value", [])]
            return {"ok": False, "error": f"work item type {self.type!r} does not exist in {self.project}", "hint": f"Use one of: {', '.join(names[:20])}"}
        return {"ok": True, "message": f"Signed in ({self.auth}); project {p.get('name', self.project)} has the {self.type} type. Nothing was created."}


class WebhookSink:
    id = "webhook"
    label = "Webhook"
    description = "Posts each incident to a webhook: Slack and Microsoft Teams incoming webhooks, or any JSON endpoint."

    def __init__(self, webhook_url: str | None = None, style: str = "slack", min_severity: str = "medium", comment_on_repeat: bool = True,
                 transport: httpx.AsyncBaseTransport | None = None) -> None:
        self.url, self.style = (webhook_url or "").strip(), style
        self.min_severity, self.comment_on_repeat = min_severity, comment_on_repeat
        self.transport = transport

    def configured(self) -> bool:
        return self.url.startswith("http")

    def _payload(self, inc: dict[str, Any], event: str, note: str | None, report_md: str | None) -> dict[str, Any]:
        head = f"{ICON.get(inc['severity'], '⚪')} [{inc['severity']}] {inc['title']}"
        body = note or f"Job {inc['job_name']} · run {(inc.get('run') or {}).get('run_id', '')} · {inc.get('hint', '')}"
        if self.style in ("slack", "teams"):
            return {"text": f"{head}\n{body}\nIncident {inc['id']} · status {inc['status']} · {inc['occurrences']} occurrence(s)"}
        return {"event": event, "note": note, "incident": {k: inc.get(k) for k in ("id", "title", "severity", "status", "job_id", "job_name", "opened",
                                                                                    "last_seen", "occurrences", "hint", "run", "failed_calls")},
                "report_markdown": report_md}

    async def _post(self, payload: dict[str, Any]) -> int:
        async with httpx.AsyncClient(timeout=15, transport=self.transport) as c:
            r = await c.post(self.url, json=payload)
        if r.status_code >= 400:
            raise HarnessError(f"webhook answered {r.status_code}: {r.text[:200]}", code="WEBHOOK_ERROR")
        return r.status_code

    async def open(self, inc: dict[str, Any], report_md: str, report_html: str) -> dict[str, Any]:
        code = await self._post(self._payload(inc, "incident.opened", None, report_md))
        return {"id": inc["id"], "ref": f"posted (HTTP {code})"}

    async def update(self, inc: dict[str, Any], delivery: dict[str, Any], note: str) -> None:
        await self._post(self._payload(inc, "incident.updated", note, None))

    async def test(self) -> dict[str, Any]:
        """Sends one test message (this is visible in the channel)."""
        code = await self._post({"text": "TimeSeries Harness: test message from the incident webhook. Nothing failed."} if self.style != "json"
                                else {"event": "test", "note": "TimeSeries Harness: test message. Nothing failed."})
        return {"ok": True, "message": f"Test message posted (HTTP {code})."}
