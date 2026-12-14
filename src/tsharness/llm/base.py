"""Provider-neutral LLM seam.

``LlmAdapter.stream(options)`` is the only abstract method. Adapters emit raw :class:`StreamChunk` values that
:func:`assemble` folds into one :class:`AssistantMessage` (text, reasoning, tool calls, usage). Errors are
normalised into :class:`LlmFailure` with stable codes so the agent loop can decide whether to retry/compact.
"""

from __future__ import annotations

import abc
from collections.abc import AsyncIterator, Callable
from dataclasses import dataclass, field
from typing import Any, Literal

from tsharness.kernel.effects import Disposer
from tsharness.kernel.errors import HarnessError


@dataclass
class ToolCall:
    id: str
    name: str
    arguments: str  # raw JSON string, parsed/validated by the tool pipeline


@dataclass
class Message:
    role: Literal["system", "user", "assistant", "tool"]
    content: str | None = None
    tool_calls: list[ToolCall] | None = None
    tool_call_id: str | None = None
    name: str | None = None
    reasoning: str | None = None
    provider_state: dict[str, Any] | None = None  # opaque provider data to replay (e.g. Anthropic thinking blocks)


@dataclass
class ToolSchema:
    name: str
    description: str
    parameters: dict[str, Any]


@dataclass
class GenerateOptions:
    messages: list[Message]
    model: str | None = None
    tools: list[ToolSchema] = field(default_factory=list)
    tool_choice: Literal["auto", "none"] = "auto"
    temperature: float | None = None
    max_tokens: int | None = None
    extra: dict[str, Any] = field(default_factory=dict)


ChunkType = Literal["text-delta", "reasoning-delta", "tool-call-delta", "usage", "finish", "provider-state"]


@dataclass
class StreamChunk:
    type: ChunkType
    text: str = ""
    index: int = 0
    id: str | None = None
    name: str | None = None
    arguments_delta: str = ""
    usage: dict[str, int] | None = None
    finish_reason: str | None = None
    state: dict[str, Any] | None = None  # provider-state: replayed verbatim with this assistant turn


@dataclass
class AssistantMessage:
    text: str = ""
    reasoning: str = ""
    tool_calls: list[ToolCall] = field(default_factory=list)
    usage: dict[str, int] = field(default_factory=dict)
    finish_reason: str | None = None
    model: str | None = None
    provider_state: dict[str, Any] | None = None


class LlmFailure(HarnessError):
    RETRYABLE = {"RATE_LIMIT", "TIMEOUT", "CONNECTION", "SERVER", "EMPTY_RESPONSE"}

    def __init__(self, message: str, code: str = "UNKNOWN"):
        super().__init__(message, code=code)

    @property
    def retryable(self) -> bool:
        return self.code in self.RETRYABLE


class LlmAdapter(abc.ABC):
    provider: str = "unknown"
    default_model: str | None = None

    @abc.abstractmethod
    def stream(self, options: GenerateOptions) -> AsyncIterator[StreamChunk]:  # pragma: no cover
        ...

    async def list_models(self) -> list[str]:
        return [self.default_model] if self.default_model else []

    @property
    def provider_info(self) -> dict[str, Any]:
        return {"provider": self.provider, "default_model": self.default_model}


async def assemble(
    chunks: AsyncIterator[StreamChunk], on_chunk: Callable[[StreamChunk], Any] | None = None
) -> AssistantMessage:
    """Fold a chunk stream into one message (the BlockAssembler)."""
    msg = AssistantMessage()
    calls: dict[int, dict[str, str]] = {}
    async for ch in chunks:
        if on_chunk is not None:
            r = on_chunk(ch)
            if hasattr(r, "__await__"):
                await r
        if ch.type == "text-delta":
            msg.text += ch.text
        elif ch.type == "reasoning-delta":
            msg.reasoning += ch.text
        elif ch.type == "tool-call-delta":
            c = calls.setdefault(ch.index, {"id": "", "name": "", "arguments": ""})
            if ch.id:
                c["id"] = ch.id
            if ch.name and not c["name"]:
                c["name"] = ch.name
            c["arguments"] += ch.arguments_delta
        elif ch.type == "usage" and ch.usage:
            for k, v in ch.usage.items():
                msg.usage[k] = msg.usage.get(k, 0) + int(v or 0)
        elif ch.type == "finish":
            msg.finish_reason = ch.finish_reason
        elif ch.type == "provider-state":
            msg.provider_state = ch.state
    for i in sorted(calls):
        c = calls[i]
        msg.tool_calls.append(ToolCall(id=c["id"] or f"call_{i}", name=c["name"], arguments=c["arguments"] or "{}"))
    return msg


class LlmService:
    """``ctx.llm``: adapter routes. A model reference is ``route`` or ``route:model``."""

    def __init__(self) -> None:
        self._adapters: dict[str, LlmAdapter] = {}
        self.default_route: str | None = None
        self.task_routes: dict[str, list[str]] = {}  # task class -> ordered model refs (first registered route wins)
        self.pins: dict[str, str] = {}  # chosen in the UI / tsh.yaml: task class (or "*" for all) -> model ref
        self.resolutions: dict[str, int] = {}

    def set_pins(self, pins: dict[str, str]) -> Disposer:
        """Pin a model for a task class ("*" = every task). Pins win over ``task_routes`` while their route is usable."""
        prev = dict(self.pins)
        self.pins.clear()
        self.pins.update({k: v for k, v in pins.items() if v})
        return Disposer(lambda: (self.pins.clear(), self.pins.update(prev)), label="llm:pins")

    def usable(self, ref: str | None) -> bool:
        if not ref:
            return False
        route = ref.split(":", 1)[0]
        return route in self._adapters and bool(getattr(self._adapters[route], "available", True))

    def set_task_routes(self, routes: dict[str, list[str] | str]) -> Disposer:
        prev = dict(self.task_routes)
        self.task_routes.update({k: [v] if isinstance(v, str) else list(v) for k, v in routes.items()})
        return Disposer(lambda: (self.task_routes.clear(), self.task_routes.update(prev)), label="llm:task-routes")

    def route_for(self, task: str) -> str | None:
        """Multi-model routing: a pinned model first, then the first configured model for the task class whose route
        is registered and has credentials."""
        for ref in (self.pins.get(task), self.pins.get("*")):
            if self.usable(ref):
                return ref
        for ref in self.task_routes.get(task) or self.task_routes.get("default") or []:
            if self.usable(ref):
                return ref
        return None

    def tasks(self) -> list[str]:
        """Task classes known to the router (agents ask for ``task:<class>``)."""
        out = ["default"]
        for t in [*self.task_routes, *self.pins]:
            if t not in out and t != "*":
                out.append(t)
        return out

    def register(self, route: str, adapter: LlmAdapter, *, default: bool = False) -> Disposer:
        if route in self._adapters:
            raise HarnessError(f"LLM route '{route}' already registered", code="DUPLICATE_ADAPTER")
        self._adapters[route] = adapter
        if default or self.default_route is None:
            self.default_route = route

        def _off() -> None:
            self._adapters.pop(route, None)
            if self.default_route == route:
                self.default_route = next(iter(self._adapters), None)

        return Disposer(_off, label=f"llm:{route}")

    def replace(self, route: str, adapter: LlmAdapter) -> Disposer:
        """Swap (or add) a route at runtime: used when a model is saved from the UI. The disposer removes it."""
        old = self._adapters.get(route)
        self._adapters[route] = adapter
        if self.default_route is None:
            self.default_route = route

        def _off() -> None:
            if self._adapters.get(route) is adapter:
                if old is not None:
                    self._adapters[route] = old
                else:
                    self._adapters.pop(route, None)
                    if self.default_route == route:
                        self.default_route = next(iter(self._adapters), None)

        return Disposer(_off, label=f"llm:{route}")

    def unregister(self, route: str) -> bool:
        if self._adapters.pop(route, None) is None:
            return False
        if self.default_route == route:
            self.default_route = next(iter(self._adapters), None)
        return True

    def routes(self) -> dict[str, LlmAdapter]:
        return dict(self._adapters)

    def resolve(self, ref: str | None = None) -> tuple[LlmAdapter, str | None]:
        if not self._adapters:
            raise LlmFailure("no LLM adapter is configured (enable llm.openai or llm.scripted)", code="NO_ADAPTER")
        route, model = None, None
        if ref and ref.startswith("task:"):
            ref = self.route_for(ref[5:])
        elif not ref and self.usable(self.pins.get("*")):
            ref = self.pins["*"]
        if ref:
            if ":" in ref and ref.split(":", 1)[0] in self._adapters:
                route, model = ref.split(":", 1)
            elif ref in self._adapters:
                route = ref
            else:
                model = ref
        route = route or self.default_route
        assert route is not None
        adapter = self._adapters[route]
        key = f"{route}:{model or adapter.default_model}"
        self.resolutions[key] = self.resolutions.get(key, 0) + 1
        return adapter, model or adapter.default_model
