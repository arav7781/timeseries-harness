from __future__ import annotations

import asyncio

import pytest

from tsharness.kernel.harness import Harness


@pytest.fixture
def make_harness(tmp_path):
    """Build a harness in an isolated project dir. Scripted LLM on, DeepSeek adapter off."""
    created: list[Harness] = []

    def _make(profile: str = "minimal", patches: list | None = None, script: list | None = None, mode: str = "auto_deny"):
        base = [
            {"id": "llm.openai", "disabled": True},
            {"id": "llm.scripted", "disabled": False, "config": {"script": []}},
            {"id": "core.tools", "config": {"policy": {"mode": mode}}},
        ]
        h = Harness.load(tmp_path, profile=profile, patches=base + (patches or []))
        if script is not None:
            h.ctx.state["scripted_adapters"]["scripted"].push(*script)
        created.append(h)
        return h

    yield _make
    for h in created:
        try:
            asyncio.run(h.stop())
        except RuntimeError:
            pass
