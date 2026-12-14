"""MCP server: expose the harness tools (and artifacts as resources) to any MCP client, e.g. Claude Code:

    claude mcp add tsh -- tsh mcp -C "/path/to/project"

Calls go through the same tool pipeline as agents (validation, guardrails, audit). ``write`` / ``external`` tools are
hidden unless ``--allow-write``; even then, guardrail escalations that require a human are refused, because an MCP
client cannot sign an approval in the audit trail.
"""

from __future__ import annotations

from typing import Any

import mcp.types as types
from mcp.server.lowlevel import Server

from tsharness.interfaces.common import dumps, jsonable

INSTRUCTIONS = (
    "TimeSeries Harness: forecasting, inventory planning and B2B supply-chain execution. Tools return compact JSON summaries "
    "plus artifact handles (ds_, fc_, inv_ ...) that other tools accept; read an artifact through the resource "
    "tsh://artifact/<handle>. Start with run_playbook(name='weekly_forecast', ...) or control_tower."
)


def build_server(h: Any, allow_write: bool = False) -> Server:
    ctx = h.ctx
    blocked = {"write", "external"} if not allow_write else set()

    # an MCP client is the human in the loop for the calls it makes; guardrail escalations still need a signed decision
    ctx.track(ctx.approvals.set_handler(lambda req: bool(allow_write and not req.requires_human)))

    def exposed() -> dict[str, Any]:
        return {t.name: t for t in ctx.tools.all() if t.risk.value not in blocked}

    async def on_list_tools(rctx: Any, params: Any) -> types.ListToolsResult:
        tools = []
        for t in sorted(exposed().values(), key=lambda x: x.name):
            risk = t.risk.value
            tools.append(types.Tool(
                name=t.name, description=f"[{risk}] {t.description}", input_schema=t.json_schema(),
                annotations=types.ToolAnnotations(read_only_hint=risk == "read", destructive_hint=risk in ("write", "external"),
                                                  idempotent_hint=risk == "read", open_world_hint=risk == "external")))
        return types.ListToolsResult(tools=tools)

    async def on_call_tool(rctx: Any, params: types.CallToolRequestParams) -> types.CallToolResult:
        if params.name not in exposed():
            why = "is a write/external tool; start the server with --allow-write" if params.name in {t.name for t in ctx.tools.all()} else "does not exist"
            return types.CallToolResult(content=[types.TextContent(type="text", text=f"tool '{params.name}' {why}")], is_error=True)
        res = await ctx.tools.invoke(params.name, dict(params.arguments or {}), agent="mcp")
        payload = jsonable({"summary": res.summary, "artifacts": res.artifacts})
        return types.CallToolResult(content=[types.TextContent(type="text", text=dumps(payload))], structured_content=payload, is_error=res.is_error)

    async def on_list_resources(rctx: Any, params: Any) -> types.ListResourcesResult:
        res = [types.Resource(name="overview", uri="tsh://overview", description="Plugins, tools, agents, playbooks and model routes", mime_type="application/json")]
        for m in ctx.artifacts.list()[-200:]:
            b = m.brief()
            res.append(types.Resource(name=b["handle"], uri=f"tsh://artifact/{b['handle']}", description=f"{b['kind']}: {b.get('description', '')}",
                                      mime_type="application/json"))
        return types.ListResourcesResult(resources=res)

    async def on_read_resource(rctx: Any, params: types.ReadResourceRequestParams) -> types.ReadResourceResult:
        uri = str(params.uri)
        if uri == "tsh://overview":
            from tsharness.interfaces.common import plugin_table

            body: Any = {"plugins": plugin_table(h), "tools": sorted(exposed()), "agents": [a.name for a in ctx.agents.list()] if ctx.has("agents") else [],
                         "playbooks": ctx.playbooks.list() if ctx.has("playbooks") else []}
        elif uri.startswith("tsh://artifact/"):
            handle = uri.rsplit("/", 1)[-1]
            if not ctx.artifacts.exists(handle):
                raise ValueError(f"unknown artifact {handle}")
            body = {"preview": ctx.artifacts.preview(handle, 50), "lineage": ctx.artifacts.lineage(handle)}
        else:
            raise ValueError(f"unknown resource {uri}")
        return types.ReadResourceResult(contents=[types.TextResourceContents(uri=uri, mime_type="application/json", text=dumps(body))])

    return Server("tsharness", version="0.2", instructions=INSTRUCTIONS, on_list_tools=on_list_tools, on_call_tool=on_call_tool,
                  on_list_resources=on_list_resources, on_read_resource=on_read_resource)


async def run_stdio(h: Any, allow_write: bool = False) -> None:
    from mcp.server.stdio import stdio_server

    server = build_server(h, allow_write)
    await h.start()
    try:
        async with stdio_server() as (read, write):
            await server.run(read, write, server.create_initialization_options())
    finally:
        await h.stop()
