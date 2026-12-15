"""Incidents plugin: provides ``ctx.incidents`` (job run monitoring, see :mod:`tsharness.scheduler.incidents`) and the
agent's read tools; the sink plugins send incidents to Azure DevOps or a webhook. Every option is a plugin setting,
so all of it is configured from the UI (Plugins → Settings), ``tsh.yaml`` or code alike."""

from __future__ import annotations

from pathlib import Path
from typing import Literal

from pydantic import BaseModel, Field

from tsharness.core.tools.definition import Risk, ToolResult, ToolRunContext, tool
from tsharness.kernel.context import Context
from tsharness.kernel.plugin import Plugin
from tsharness.scheduler.incidents import IncidentService, report_md
from tsharness.scheduler.sinks import AzureDevOpsSink, WebhookSink

Severity = Literal["low", "medium", "high"]


class IncidentsPlugin(Plugin):
    name = "incidents"
    inject = ("tools",)
    provides = ("incidents",)
    description = "Job run monitoring: a failed run, or a failed tool call inside one, opens an incident with a report; sinks (Azure DevOps, webhooks) receive it."

    class Config(BaseModel):
        path: str | None = Field(default=None, description="Folder for incidents.json (default <home>/scheduler)")
        open_on: Literal["any_tool_error", "run_failed"] = Field(
            default="any_tool_error", description="any_tool_error: also when the run recovered from a failed tool call; run_failed: only failed runs")
        auto_resolve: bool = Field(default=True, description="Resolve a job's open incident when its next run succeeds")

    def apply(self, ctx: Context, config: Config) -> None:
        root = Path(config.path) if config.path else Path(ctx.state.get("home", ".tsh")) / "scheduler"
        svc = IncidentService(ctx, root, open_on=config.open_on, auto_resolve=config.auto_resolve)
        ctx.provide("incidents", svc)

        class ListArgs(BaseModel):
            status: Literal["active", "open", "acknowledged", "resolved", "all"] = Field(default="active", description="active = open or acknowledged")
            job_id: str | None = None
            limit: int = Field(default=20, ge=1, le=100)

        @tool(risk=Risk.READ, args=ListArgs, concurrency_safe=True, tags={"jobs", "incidents"},
              description="Incidents from scheduled job runs: what failed, when, how often, and where it was filed (Azure DevOps, webhook).")
        def list_incidents(args: ListArgs, run: ToolRunContext) -> ToolResult:
            items = svc.list(None if args.status == "all" else args.status, args.job_id, args.limit)
            return ToolResult(summary={"count": len(items), "incidents": [svc.brief(i) for i in items], "sinks": svc.sinks_info()})

        class GetArgs(BaseModel):
            incident_id: str

        @tool(risk=Risk.READ, args=GetArgs, concurrency_safe=True, tags={"jobs", "incidents"},
              description="One incident's full report: the failing tool calls with errors, a hint, the run and the tool timeline.")
        def get_incident(args: GetArgs, run: ToolRunContext) -> ToolResult:
            inc = svc.get(args.incident_id)
            return ToolResult(summary={"incident": svc.brief(inc), "report_markdown": report_md(inc)})

        for t in (list_incidents, get_incident):
            ctx.track(ctx.tools.register(t))


class AzureDevOpsIncidentsPlugin(Plugin):
    name = "incidents.azure_devops"
    inject = ("incidents",)
    description = "Files each job incident as an Azure DevOps work item and comments on it when the failure repeats, is acknowledged or recovers."

    class Config(BaseModel):
        organization: str = Field(default="", description="Organization, e.g. https://dev.azure.com/contoso (or just contoso)")
        project: str = Field(default="", description="Project the work items go to")
        work_item_type: str = Field(default="Bug", description="Bug, Issue, Task, or your process' own type")
        area_path: str | None = Field(default=None, description="Optional, e.g. Project\\Data platform")
        iteration_path: str | None = None
        assigned_to: str | None = Field(default=None, description="Optional: a person or group (email or display name)")
        tags: list[str] = Field(default_factory=lambda: ["tsh", "incident"])
        auth: Literal["entra", "pat"] = Field(
            default="entra", description="entra: your Azure sign-in (az login), a managed identity or a service principal; pat: a personal access token")
        pat_token: str | None = Field(default=None, description="Personal access token with Work Items: Read & write (only for auth: pat)")
        min_severity: Severity = Field(default="medium", description="File incidents at or above this severity")
        comment_on_repeat: bool = Field(default=True, description="Comment on the work item each time the failure happens again")
        extra_fields: dict[str, str] = Field(default_factory=dict,
                                             description="Fields your process requires, e.g. {\"Microsoft.VSTS.Common.Priority\": \"2\"}")

    def apply(self, ctx: Context, config: Config) -> None:
        ctx.track(ctx.incidents.register_sink(AzureDevOpsSink(**config.model_dump())))


class WebhookIncidentsPlugin(Plugin):
    name = "incidents.webhook"
    inject = ("incidents",)
    description = "Posts each job incident to a webhook: Slack or Microsoft Teams incoming webhooks, or any JSON endpoint (PagerDuty, Opsgenie, your own)."

    class Config(BaseModel):
        webhook_url: str | None = Field(default=None, description="The webhook URL (kept in .tsh/secrets.env: it is a secret)")
        style: Literal["slack", "teams", "json"] = Field(default="slack", description="slack / teams: a text message; json: the incident and its report")
        min_severity: Severity = Field(default="medium")
        comment_on_repeat: bool = Field(default=True, description="Post again when the failure repeats")

    def apply(self, ctx: Context, config: Config) -> None:
        ctx.track(ctx.incidents.register_sink(WebhookSink(**config.model_dump())))
