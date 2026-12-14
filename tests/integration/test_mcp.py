"""MCP server over real stdio: an MCP client spawns `tsh mcp`, lists tools (write tools hidden by default), calls a
compute tool, gets a write tool refused, and reads an artifact back as a resource."""

from __future__ import annotations

import json
import os
import sys
from pathlib import Path

from mcp import ClientSession
from mcp.client.stdio import StdioServerParameters, stdio_client

from tsharness.datasets.synthetic import generate_retail


async def test_mcp_stdio_roundtrip(tmp_path: Path):
    paths = generate_retail(seed=5, n_weeks=80).save(tmp_path / "data")
    (tmp_path / "tsh.yaml").write_text("profile: default\npatch:\n  - id: llm.openai\n    disabled: true\n")
    tsh = Path(sys.executable).parent / "tsh"
    params = StdioServerParameters(command=str(tsh), args=["mcp", "-C", str(tmp_path)], cwd=str(tmp_path),
                                   env={**os.environ, "PYTHONWARNINGS": "ignore"})
    async with stdio_client(params) as streams:
        read, write = streams[0], streams[1]
        async with ClientSession(read, write) as s:
            await s.initialize()
            tools = {t.name: t for t in (await s.list_tools()).tools}
            assert "load_dataset" in tools and "control_tower" in tools
            assert "approve_purchase_orders" not in tools and "send_documents" not in tools  # write/external hidden
            assert tools["control_tower"].annotations.read_only_hint is True

            r = await s.call_tool("load_dataset", {"source": paths["sales"], "id_cols": ["region", "store", "sku"], "time_col": "date",
                                                   "target_col": "units", "freq": "W-SUN"})
            assert not r.is_error, r.content[0].text[:500]
            body = json.loads(r.content[0].text)
            handle = body["summary"]["handle"]
            assert handle.startswith("ds_")

            r = await s.call_tool("dq_check", {"handle": handle})
            assert not r.is_error and json.loads(r.content[0].text)["summary"]["scorecard"]["issues"] > 0

            refused = await s.call_tool("approve_purchase_orders", {"doc_ids": ["x"]})
            assert refused.is_error and "allow-write" in refused.content[0].text

            res = await s.list_resources()
            uris = [str(x.uri) for x in res.resources]
            assert "tsh://overview" in uris and f"tsh://artifact/{handle}" in uris
            doc = await s.read_resource(f"tsh://artifact/{handle}")
            assert "preview_csv" in doc.contents[0].text
