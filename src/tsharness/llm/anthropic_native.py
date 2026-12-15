"""Native Claude adapter (Anthropic Messages API through the official ``anthropic`` SDK).

Config (``llm.anthropic`` row; add models from Settings → Models or here)::

    providers:
      claude:
        api_key: ${env:ANTHROPIC_API_KEY:-}   # blank + auth: environment = this machine's key or `ant auth login`
        model: claude-opus-5-5
        effort: high

What it does beyond plain chat:

* adaptive thinking, streamed as reasoning (``display: summarized``), and the raw content blocks are kept as
  ``provider_state`` so thinking blocks go back unchanged with the next tool-use turn;
* server-side refusal fallbacks on the models that support them, and ``drop_block`` for thinking blocks whose
  history changed (the harness compacts long sessions);
* prompt caching of the stable prefix (system prompt + tools) for multi-step agent turns.

The SDK is optional (``uv pip install anthropic`` or the ``anthropic`` extra); without it the route stays registered but is reported as
unavailable, so the model router skips it.
"""

from __future__ import annotations

import importlib.util
import json
import os
import re
import sys
from collections.abc import AsyncIterator
from typing import Any

from pydantic import BaseModel, Field

from tsharness.kernel.context import Context
from tsharness.kernel.plugin import Plugin
from tsharness.llm.base import GenerateOptions, LlmAdapter, LlmFailure, LlmService, Message, StreamChunk

# models that accept the server-side `fallbacks` parameter (Claude API only)
FALLBACK_MODELS = {"claude-fable-5-2", "claude-fable-5-1", "claude-mythos-5-2", "claude-mythos-5-1", "claude-opus-5-5",
                   "claude-opus-5", "claude-sonnet-5-5"}
# models whose thinking blocks are bound to the conversation prefix (preserved thinking)
BOUND_THINKING_MODELS = {"claude-fable-5-2", "claude-fable-5-1", "claude-mythos-5-2", "claude-mythos-5-1", "claude-opus-5-5",
                         "claude-sonnet-5-5"}
BETA_FALLBACK = "server-side-fallback-2026-07-01"
BETA_BINDING = "thinking-binding-controls-2026-08-01"
STOP_MAP = {"end_turn": "stop", "tool_use": "tool_calls", "max_tokens": "length", "stop_sequence": "stop",
            "refusal": "refusal", "pause_turn": "pause", "model_context_window_exceeded": "length"}


class AnthropicConfig(BaseModel):
    api_key: str = ""
    auth: str = "api_key"  # api_key | environment (ANTHROPIC_API_KEY / ANTHROPIC_AUTH_TOKEN / `ant auth login`)
    model: str = "claude-opus-5-5"
    base_url: str | None = None  # a gateway in front of the Anthropic API; beta features then default to off
    timeout_s: float = 600.0
    max_tokens: int = 32000
    effort: str | None = "high"  # low | medium | high | xhigh | max; None = the model's default
    thinking: str = "auto"  # auto (adaptive where supported) | adaptive | off
    thinking_display: str = "summarized"  # summarized (stream reasoning) | omitted
    refusal_fallbacks: bool = True
    prompt_cache: bool = True
    eager_tool_streaming: bool = True
    native_features: bool | None = None  # beta headers and body fields; default: on unless base_url is set
    label: str | None = None


def _version(model: str) -> tuple[str, float] | None:
    m = re.match(r"^claude-(opus|sonnet|haiku|fable|mythos)-(\d+)(?:-(\d+))?(?:$|-\d{8}$)", model)
    if not m:
        return None
    major, minor = int(m.group(2)), int(m.group(3) or 0)
    if minor > 20:  # a date suffix, not a minor version
        minor = 0
    return m.group(1), major + minor / 10


def supports_adaptive(model: str) -> bool:
    v = _version(model)
    return bool(v) and (v[0] in ("fable", "mythos") or v[1] >= 4.6)  # type: ignore[index]


def _dump(block: Any) -> dict[str, Any]:
    if isinstance(block, dict):
        return block
    return block.model_dump(mode="json", by_alias=True, exclude_none=True)


def replayable(blocks: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Blocks of an earlier assistant turn as they go back to the API. After a mid-output refusal fallback, everything
    before the last ``fallback`` block except text is left out; the ``fallback`` block itself stays where it was."""
    last = max((i for i, b in enumerate(blocks) if b.get("type") == "fallback"), default=-1)
    out = []
    for i, b in enumerate(blocks):
        if i < last and b.get("type") not in ("text",):
            continue
        if b.get("type") == "text" and not b.get("text"):
            continue
        out.append(b)
    return out


def tool_uses(blocks: list[dict[str, Any]]) -> list[dict[str, Any]]:
    last = max((i for i, b in enumerate(blocks) if b.get("type") == "fallback"), default=-1)
    return [b for b in blocks[last + 1:] if b.get("type") == "tool_use"]


def to_anthropic(messages: list[Message]) -> tuple[str, list[dict[str, Any]]]:
    """Harness messages -> (system, Messages API turns). Consecutive same-role turns are merged; tool results become
    ``tool_result`` blocks at the start of the next user turn."""
    system: list[str] = []
    out: list[dict[str, Any]] = []

    def push(role: str, blocks: list[dict[str, Any]]) -> None:
        if not blocks:
            return
        if out and out[-1]["role"] == role:
            out[-1]["content"].extend(blocks)
        else:
            out.append({"role": role, "content": list(blocks)})

    for m in messages:
        if m.role == "system":
            if m.content:
                system.append(m.content)
        elif m.role == "user":
            push("user", [{"type": "text", "text": m.content}] if m.content else [])
        elif m.role == "tool":
            push("user", [{"type": "tool_result", "tool_use_id": m.tool_call_id or "", "content": m.content or "(no output)"}])
        elif m.role == "assistant":
            st = m.provider_state or {}
            if st.get("protocol") == "anthropic" and st.get("blocks"):
                push("assistant", replayable(st["blocks"]))
                continue
            blocks: list[dict[str, Any]] = [{"type": "text", "text": m.content}] if m.content else []
            for c in m.tool_calls or []:
                try:
                    args = json.loads(c.arguments or "{}")
                except json.JSONDecodeError:
                    args = {"_raw": c.arguments}
                blocks.append({"type": "tool_use", "id": c.id, "name": c.name, "input": args if isinstance(args, dict) else {"value": args}})
            push("assistant", blocks)
    if not out or out[0]["role"] != "user":
        out.insert(0, {"role": "user", "content": [{"type": "text", "text": "(start)"}]})
    if out[-1]["role"] == "assistant":  # newer models take no assistant prefill
        out.append({"role": "user", "content": [{"type": "text", "text": "Continue."}]})
    return "\n\n".join(system), out


class AnthropicAdapter(LlmAdapter):
    def __init__(self, name: str, cfg: AnthropicConfig) -> None:
        self.provider = name
        self.cfg = cfg
        self.default_model = cfg.model
        self._client: Any = None

    # -- client --------------------------------------------------------------------------------------------------------
    @staticmethod
    def sdk_installed() -> bool:
        if sys.modules.get("anthropic") is not None:
            return True
        importlib.invalidate_caches()  # installed while the server runs: no restart needed (the SDK is imported lazily)
        try:
            return importlib.util.find_spec("anthropic") is not None
        except (ImportError, ValueError):
            return False

    @property
    def native(self) -> bool:
        return self.cfg.native_features if self.cfg.native_features is not None else not self.cfg.base_url

    @property
    def client(self) -> Any:
        if self._client is None:
            try:
                import anthropic
            except ImportError as e:
                raise LlmFailure("Claude needs the Anthropic SDK: uv pip install anthropic", code="MISSING_DRIVER") from e
            kw: dict[str, Any] = {"timeout": self.cfg.timeout_s, "max_retries": 2}
            if self.cfg.base_url:
                kw["base_url"] = self.cfg.base_url
            if self.cfg.api_key:
                kw["api_key"] = self.cfg.api_key
            elif self.cfg.auth != "environment":
                raise LlmFailure(f"no API key for '{self.provider}'. Add it in Settings → Models, or choose "
                                 "'this machine' to use ANTHROPIC_API_KEY / `ant auth login`.", code="AUTH")
            self._client = anthropic.AsyncAnthropic(**kw)
        return self._client

    @property
    def available(self) -> bool:
        if not self.sdk_installed():
            return False
        if self.cfg.api_key:
            return True
        return self.cfg.auth == "environment"

    @property
    def provider_info(self) -> dict[str, Any]:
        return {"provider": self.provider, "protocol": "anthropic", "base_url": self.cfg.base_url or "https://api.anthropic.com",
                "default_model": self.cfg.model, "auth": self.cfg.auth, "label": self.cfg.label, "sdk": self.sdk_installed()}

    # -- errors --------------------------------------------------------------------------------------------------------
    @staticmethod
    def _normalize(e: Exception) -> LlmFailure:
        if isinstance(e, LlmFailure):
            return e
        import anthropic

        def isa(name: str) -> bool:
            cls = getattr(anthropic, name, None)
            return isinstance(cls, type) and isinstance(e, cls)

        msg = str(getattr(e, "message", None) or e)
        if isa("RateLimitError"):
            return LlmFailure(msg, "RATE_LIMIT")
        if isa("APITimeoutError"):
            return LlmFailure(msg, "TIMEOUT")
        if isa("APIConnectionError"):
            return LlmFailure(msg, "CONNECTION")
        if isa("AuthenticationError") or isa("PermissionDeniedError"):
            return LlmFailure(msg, "AUTH")
        if isa("NotFoundError"):
            return LlmFailure(f"{msg} (check the model id)", "BAD_REQUEST")
        if isa("BadRequestError"):
            low = msg.lower()
            if "prompt is too long" in low or ("context" in low and ("window" in low or "too long" in low or "exceed" in low)):
                return LlmFailure(msg, "CONTEXT_WINDOW_EXCEEDED")
            return LlmFailure(msg, "BAD_REQUEST")
        status = int(getattr(e, "status_code", 0) or 0)
        if isa("InternalServerError") or status >= 500:
            return LlmFailure(msg, "SERVER")  # includes 529 overloaded
        if isa("APIStatusError"):
            return LlmFailure(msg, "BAD_REQUEST")
        return LlmFailure(f"{type(e).__name__}: {msg}", "UNKNOWN")

    # -- request -------------------------------------------------------------------------------------------------------
    def build_request(self, options: GenerateOptions) -> tuple[dict[str, Any], list[str]]:
        cfg = self.cfg
        model = options.model or cfg.model
        system, msgs = to_anthropic(options.messages)
        kw: dict[str, Any] = {"model": model, "max_tokens": options.max_tokens or cfg.max_tokens, "messages": msgs}
        extra: dict[str, Any] = {}
        betas: list[str] = []
        if system:
            kw["system"] = system
        tools = [{"name": t.name, "description": t.description, "input_schema": t.parameters or {"type": "object", "properties": {}}}
                 for t in options.tools]
        if tools and options.tool_choice != "none":
            if cfg.eager_tool_streaming and self.native:
                for t in tools:
                    t["eager_input_streaming"] = True
        elif any(b.get("type") == "tool_use" for m in msgs for b in m["content"]):
            # earlier turns used tools but none are offered now: declare them and forbid new calls
            names = sorted({b["name"] for m in msgs for b in m["content"] if b.get("type") == "tool_use"})
            tools = tools or [{"name": n, "description": "Not available in this step.", "input_schema": {"type": "object"}} for n in names]
        if tools:
            kw["tools"] = tools
            if options.tool_choice == "none":
                kw["tool_choice"] = {"type": "none"}
        mode = cfg.thinking
        if mode == "adaptive" or (mode == "auto" and supports_adaptive(model)):
            th: dict[str, Any] = {"type": "adaptive", "display": cfg.thinking_display}
            if self.native and model in BOUND_THINKING_MODELS:
                th["block_binding"] = {"prefix_mismatch_behavior": "drop_block"}  # compaction rewrites old turns
                betas.append(BETA_BINDING)
            kw["thinking"] = th
        if cfg.effort and supports_adaptive(model):
            extra["output_config"] = {"effort": cfg.effort}
        if self.native and cfg.refusal_fallbacks and model in FALLBACK_MODELS:
            extra["fallbacks"] = "default"
            betas.append(BETA_FALLBACK)
        if self.native and cfg.prompt_cache:
            extra["cache_control"] = {"type": "ephemeral"}
        if extra:
            kw["extra_body"] = extra
        return kw, betas

    async def stream(self, options: GenerateOptions) -> AsyncIterator[StreamChunk]:
        kw, betas = self.build_request(options)
        try:
            client = self.client
            cm = client.beta.messages.stream(**kw, betas=betas) if betas else client.messages.stream(**kw)
            async with cm as stream:
                async for event in stream:
                    if getattr(event, "type", None) != "content_block_delta":
                        continue
                    d = event.delta
                    dt = getattr(d, "type", None)
                    if dt == "text_delta" and d.text:
                        yield StreamChunk(type="text-delta", text=d.text)
                    elif dt == "thinking_delta" and getattr(d, "thinking", ""):
                        yield StreamChunk(type="reasoning-delta", text=d.thinking)
                final = await stream.get_final_message()
        except LlmFailure:
            raise
        except Exception as e:  # noqa: BLE001
            raise self._normalize(e) from e

        blocks = [_dump(b) for b in final.content or []]
        stop = getattr(final, "stop_reason", None)
        has_text = any(b.get("type") == "text" and b.get("text") for b in blocks)
        calls = tool_uses(blocks) if stop not in ("max_tokens", "refusal", "model_context_window_exceeded") else []
        if stop == "refusal" and not has_text:
            det = getattr(final, "stop_details", None)
            cat = getattr(det, "category", None) if det is not None else None
            raise LlmFailure(f"Claude declined this request{f' ({cat})' if cat else ''}. Rephrase it or pin another model.", code="REFUSAL")
        for i, b in enumerate(calls):
            yield StreamChunk(type="tool-call-delta", index=i, id=b.get("id"), name=b.get("name"), arguments_delta=json.dumps(b.get("input") or {}))
        u = getattr(final, "usage", None)
        if u is not None:
            cr = int(getattr(u, "cache_read_input_tokens", 0) or 0)
            cw = int(getattr(u, "cache_creation_input_tokens", 0) or 0)
            yield StreamChunk(type="usage", usage={"input_tokens": int(getattr(u, "input_tokens", 0) or 0) + cr + cw,
                                                   "output_tokens": int(getattr(u, "output_tokens", 0) or 0), "cached_tokens": cr})
        yield StreamChunk(type="provider-state", state={"protocol": "anthropic", "model": getattr(final, "model", None), "blocks": blocks})
        yield StreamChunk(type="finish", finish_reason=STOP_MAP.get(str(stop), str(stop)))

    async def list_models(self) -> list[str]:
        try:
            ids = [m.id async for m in self.client.models.list()]
        except Exception as e:  # noqa: BLE001
            raise self._normalize(e) from e
        return sorted(ids)


class AnthropicPlugin(Plugin):
    name = "llm.anthropic"
    inject = ("llm",)
    description = "Native Claude adapter (Anthropic API): adaptive thinking, tool use, prompt caching, refusal fallbacks."

    class Config(BaseModel):
        default: str | None = None
        providers: dict[str, AnthropicConfig] = Field(default_factory=dict)

    def apply(self, ctx: Context, config: Config) -> None:
        svc: LlmService = ctx.llm
        for name, pcfg in config.providers.items():
            ctx.track(svc.register(name, AnthropicAdapter(name, pcfg), default=(name == config.default)))


def env_has_anthropic_key() -> bool:
    return bool(os.environ.get("ANTHROPIC_API_KEY") or os.environ.get("ANTHROPIC_AUTH_TOKEN"))
