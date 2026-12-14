"""Tool definitions.

A tool is a typed function ``fn(args: ArgsModel, run: ToolRunContext) -> ToolResult | dict``. Its pydantic
``Args`` model becomes the JSON schema sent to the LLM; ``risk`` drives the approval policy.
"""

from __future__ import annotations

import asyncio
import inspect
import sys
from collections.abc import Callable
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, get_type_hints

from pydantic import BaseModel


class Risk(str, Enum):
    READ = "read"  # reads data / metadata, no side effects
    COMPUTE = "compute"  # computes new artifacts (never mutates inputs)
    WRITE = "write"  # writes outside the harness (warehouse write-back, file export)
    EXTERNAL = "external"  # talks to people/systems (email, tickets)


@dataclass
class ToolResult:
    summary: dict[str, Any]
    artifacts: list[str] = field(default_factory=list)
    display: str | None = None
    is_error: bool = False

    def to_content(self, max_chars: int = 12000) -> str:
        import json

        payload: dict[str, Any] = dict(self.summary)
        if self.artifacts:
            payload["artifacts"] = self.artifacts
        if self.is_error:
            payload = {"error": True, **payload}
        text = json.dumps(payload, default=str, ensure_ascii=False)
        if len(text) > max_chars:
            text = text[: max_chars - 60] + f'... [truncated {len(text) - max_chars + 60} chars]"'
        return text


@dataclass
class ToolRunContext:
    ctx: Any  # Context (typed Any to avoid an import cycle)
    session_id: str | None = None
    agent: str | None = None
    call_id: str | None = None
    cancel: asyncio.Event | None = None
    progress: Callable[[str], None] | None = None
    depth: int = 0

    @property
    def artifacts(self) -> Any:
        return self.ctx.get("artifacts")

    def report(self, message: str) -> None:
        if self.progress:
            self.progress(message)


@dataclass
class ToolDefinition:
    name: str
    description: str
    Args: type[BaseModel]
    fn: Callable[..., Any]
    risk: Risk = Risk.COMPUTE
    timeout_s: float = 900.0
    concurrency_safe: bool = False
    tags: frozenset[str] = frozenset()
    guidance: str = ""
    facts: Callable[[Any, Any], dict[str, Any]] | None = None  # (args, ctx) -> facts for guardrails (value, partners...)

    @property
    def is_async(self) -> bool:
        return inspect.iscoroutinefunction(self.fn)

    def json_schema(self) -> dict[str, Any]:
        schema = self.Args.model_json_schema()
        schema.pop("title", None)
        schema.setdefault("type", "object")
        schema.setdefault("properties", {})
        return schema

    def describe(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "description": self.description,
            "risk": self.risk.value,
            "tags": sorted(self.tags),
            "parameters": self.json_schema(),
        }


class NoArgs(BaseModel):
    pass


def tool(
    name: str | None = None,
    *,
    risk: Risk | str = Risk.COMPUTE,
    description: str | None = None,
    timeout_s: float = 900.0,
    concurrency_safe: bool = False,
    tags: set[str] | frozenset[str] | tuple[str, ...] = (),
    guidance: str = "",
    args: type[BaseModel] | None = None,
    facts: Callable[[Any, Any], dict[str, Any]] | None = None,
) -> Callable[[Callable[..., Any]], ToolDefinition]:
    """Decorator: ``@tool(risk="read") def profile_dataset(args: ProfileArgs, run: ToolRunContext): ...``

    The Args model is taken from the first parameter's annotation (resolved against the defining scope, so
    models declared inside a plugin's ``apply`` work) or passed explicitly with ``args=``.
    """

    def deco(fn: Callable[..., Any]) -> ToolDefinition:
        args_model: type[BaseModel] = args or NoArgs
        if args is None:
            caller_locals = sys._getframe(1).f_locals
            try:
                hints = get_type_hints(fn, globalns=fn.__globals__, localns=dict(caller_locals))
            except Exception:  # noqa: BLE001
                hints = {}
            params = list(inspect.signature(fn).parameters)
            if params:
                ann = hints.get(params[0])
                if isinstance(ann, type) and issubclass(ann, BaseModel) and ann is not BaseModel:
                    args_model = ann
        doc = inspect.getdoc(fn) or ""
        return ToolDefinition(
            name=name or fn.__name__,
            description=(description or doc).strip(),
            Args=args_model,
            fn=fn,
            risk=Risk(risk),
            timeout_s=timeout_s,
            concurrency_safe=concurrency_safe,
            tags=frozenset(tags),
            guidance=guidance,
            facts=facts,
        )

    return deco
