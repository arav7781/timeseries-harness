"""``llm.core``: provides ``ctx.llm`` (adapter routes). Adapter plugins inject it and register routes."""

from __future__ import annotations

from pydantic import BaseModel, Field

from tsharness.kernel.context import Context
from tsharness.kernel.plugin import Plugin
from tsharness.llm.base import LlmService


class LlmCorePlugin(Plugin):
    name = "llm.core"
    provides = ("llm",)
    description = "LLM adapter registry (routes like 'deepseek' or 'deepseek:deepseek-chat') and model pins per task."

    class Config(BaseModel):
        pins: dict[str, str] = Field(default_factory=dict, description='task class (or "*" for every task) -> model ref, e.g. {"*": "claude:claude-opus-5-5"}')

    def apply(self, ctx: Context, config: Config) -> None:
        svc = LlmService()
        if config.pins:
            svc.set_pins(config.pins)
        ctx.provide("llm", svc)
