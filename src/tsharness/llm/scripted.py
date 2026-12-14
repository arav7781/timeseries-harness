"""Scripted adapter: replays a fixed sequence of steps. Used by tests and offline demos (no network).

A step is ``{"text": "..."}``, ``{"tool_calls": [{"name": ..., "arguments": {...}}]}``, or a callable
``(GenerateOptions) -> step`` so scripts can react to earlier tool results (e.g. reuse a returned handle).
"""

from __future__ import annotations

import json
import re
from collections.abc import AsyncIterator, Callable
from typing import Any

from pydantic import BaseModel, Field

from tsharness.kernel.context import Context
from tsharness.kernel.plugin import Plugin
from tsharness.llm.base import GenerateOptions, LlmAdapter, LlmService, StreamChunk

Step = dict[str, Any] | Callable[[GenerateOptions], dict[str, Any]]


class ScriptedAdapter(LlmAdapter):
    provider = "scripted"
    default_model = "scripted-1"

    def __init__(self, script: list[Step] | None = None, *, loop_last: bool = False) -> None:
        self.script: list[Step] = list(script or [])
        self.calls: list[GenerateOptions] = []
        self.loop_last = loop_last
        self._i = 0

    def push(self, *steps: Step) -> None:
        self.script.extend(steps)

    async def stream(self, options: GenerateOptions) -> AsyncIterator[StreamChunk]:
        self.calls.append(options)
        if self._i < len(self.script):
            step = self.script[self._i]
            self._i += 1
        elif self.loop_last and self.script:
            step = self.script[-1]
        else:
            step = {"text": "Done."}
        if callable(step):
            step = step(options)
        if options.tool_choice == "none" or not options.tools:
            step = {k: v for k, v in step.items() if k != "tool_calls"}
            if "text" not in step:
                step["text"] = "Done."
        if step.get("text"):
            text = step["text"]
            for i in range(0, len(text), 40):
                yield StreamChunk(type="text-delta", text=text[i : i + 40])
        for i, call in enumerate(step.get("tool_calls", [])):
            args = call.get("arguments", {})
            yield StreamChunk(
                type="tool-call-delta",
                index=i,
                id=call.get("id", f"call_{self._i}_{i}"),
                name=call["name"],
                arguments_delta=args if isinstance(args, str) else json.dumps(args),
            )
        yield StreamChunk(type="usage", usage={"input_tokens": 10, "output_tokens": 5})
        yield StreamChunk(type="finish", finish_reason="tool_calls" if step.get("tool_calls") else "stop")


def last_tool_result(options: GenerateOptions) -> dict[str, Any]:
    """Helper for scripts: the parsed JSON of the most recent tool message."""
    for m in reversed(options.messages):
        if m.role == "tool" and m.content:
            try:
                return json.loads(m.content)
            except json.JSONDecodeError:
                return {"raw": m.content}
    return {}


def find_handle(options: GenerateOptions, prefix: str) -> str | None:
    """Helper for scripts: newest artifact handle with ``prefix`` (e.g. 'ds') in any tool message."""
    pat = re.compile(rf"\b{prefix}_[0-9a-f]{{10}}\b")
    for m in reversed(options.messages):
        if m.role == "tool" and m.content:
            found = pat.findall(m.content)
            if found:
                return found[-1]
    return None


class ScriptedPlugin(Plugin):
    name = "llm.scripted"
    inject = ("llm",)
    description = "Deterministic scripted LLM for tests and offline demos."

    class Config(BaseModel):
        route: str = "scripted"
        default: bool = True
        script: list[dict[str, Any]] = Field(default_factory=list)

    def apply(self, ctx: Context, config: Config) -> None:
        svc: LlmService = ctx.llm
        adapter = ScriptedAdapter(config.script)
        ctx.track(svc.register(config.route, adapter, default=config.default))
        ctx.state.setdefault("scripted_adapters", {})[config.route] = adapter
