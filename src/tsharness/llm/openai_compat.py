"""OpenAI-compatible adapter: DeepSeek (default), OpenAI, Azure OpenAI, Google Gemini / Vertex AI, OpenRouter, Groq,
Mistral, xAI, Together, Fireworks, Cerebras, Databricks model serving, LiteLLM, Ollama, vLLM, LM Studio, ...

Config (``llm.openai`` row)::

    default: deepseek
    providers:
      deepseek: {base_url: https://api.deepseek.com, api_key: ${env:DEEPSEEK_API_KEY:-}, model: deepseek-chat}
      ollama:   {base_url: http://localhost:11434/v1, api_key: ollama, model: qwen3:14b}

Model ids are not hard-coded: ``tsh doctor`` lists what the endpoint serves (``GET /models``).

``auth`` picks how requests are signed: ``api_key`` (default), ``none`` (local servers), ``gcp_adc`` (Vertex AI: a
Google access token from Application Default Credentials, refreshed before it expires) or ``azure_ad`` (Azure OpenAI
with Entra ID through ``azure-identity``).
"""

from __future__ import annotations

import json
import time
from collections.abc import AsyncIterator
from typing import Any

from pydantic import BaseModel, Field

from tsharness.kernel.context import Context
from tsharness.kernel.plugin import Plugin
from tsharness.llm.base import GenerateOptions, LlmAdapter, LlmFailure, LlmService, Message, StreamChunk


class ProviderConfig(BaseModel):
    base_url: str = "https://api.deepseek.com"
    api_key: str = ""
    model: str = "deepseek-chat"
    timeout_s: float = 300.0
    include_usage: bool = True
    max_tokens: int | None = 8192
    temperature: float | None = None
    echo_reasoning: bool = False  # send reasoning_content back within a tool-call turn (thinking models)
    extra_body: dict[str, Any] = Field(default_factory=dict)
    azure_api_version: str | None = None  # set to use AzureOpenAI (base_url = https://<res>.openai.azure.com)
    auth: str = "api_key"  # api_key | none | gcp_adc | azure_ad
    max_tokens_param: str = "max_tokens"  # OpenAI's newer models want max_completion_tokens (switched automatically on a 400)
    headers: dict[str, str] = Field(default_factory=dict)  # extra request headers (e.g. OpenRouter's X-Title)
    label: str | None = None  # display name in the UI


def _to_wire(m: Message, echo_reasoning: bool) -> dict[str, Any]:
    d: dict[str, Any] = {"role": m.role}
    if m.role == "tool":
        d["tool_call_id"] = m.tool_call_id
        d["content"] = m.content or ""
        return d
    d["content"] = m.content if m.content is not None else ("" if m.role != "assistant" else None)
    if m.tool_calls:
        d["tool_calls"] = [
            {"id": c.id, "type": "function", "function": {"name": c.name, "arguments": c.arguments or "{}"}}
            for c in m.tool_calls
        ]
    if echo_reasoning and m.role == "assistant" and m.reasoning:
        d["reasoning_content"] = m.reasoning
    return d


class OpenAICompatAdapter(LlmAdapter):
    def __init__(self, name: str, cfg: ProviderConfig) -> None:
        self.provider = name
        self.cfg = cfg
        self.default_model = cfg.model
        self._client: Any = None
        self._token_exp = 0.0
        self._mt_param = cfg.max_tokens_param

    def _gcp_token(self) -> str:
        """Google access token from Application Default Credentials (gcloud auth application-default login,
        a service account or the metadata server)."""
        try:
            import google.auth
            import google.auth.transport.requests
        except ImportError as e:
            raise LlmFailure("Vertex AI needs google-auth: uv pip install google-auth", code="MISSING_DRIVER") from e
        try:
            creds, _ = google.auth.default(scopes=["https://www.googleapis.com/auth/cloud-platform"])
            creds.refresh(google.auth.transport.requests.Request())
        except Exception as e:  # noqa: BLE001
            raise LlmFailure(f"no Google credentials: {e}. Run `gcloud auth application-default login`.", code="AUTH") from e
        exp = getattr(creds, "expiry", None)
        self._token_exp = exp.timestamp() if exp is not None else time.time() + 3000
        return str(creds.token)

    @property
    def client(self) -> Any:
        cfg = self.cfg
        if self._client is not None and cfg.auth == "gcp_adc" and time.time() > self._token_exp - 300:
            self._client = None  # token about to expire: build a client with a fresh one
        if self._client is None:
            import openai

            common: dict[str, Any] = {"timeout": cfg.timeout_s, "max_retries": 0}
            if cfg.headers:
                common["default_headers"] = dict(cfg.headers)
            if cfg.auth == "azure_ad":
                try:
                    from azure.identity import DefaultAzureCredential, get_bearer_token_provider
                except ImportError as e:
                    raise LlmFailure("Entra ID sign-in needs azure-identity: uv pip install azure-identity", code="MISSING_DRIVER") from e
                tp = get_bearer_token_provider(DefaultAzureCredential(), "https://cognitiveservices.azure.com/.default")
                self._client = openai.AsyncAzureOpenAI(azure_endpoint=cfg.base_url, azure_ad_token_provider=tp,
                                                       api_version=cfg.azure_api_version or "2024-10-21", **common)
                return self._client
            key = cfg.api_key
            if cfg.auth == "gcp_adc":
                key = self._gcp_token()
            elif cfg.auth == "none":
                key = key or "not-needed"
            if not key:
                raise LlmFailure(
                    f"no API key for provider '{self.provider}'. Add it in Settings → Models, tsh.yaml or the environment "
                    "(e.g. export DEEPSEEK_API_KEY=...)",
                    code="AUTH",
                )
            if cfg.azure_api_version:
                self._client = openai.AsyncAzureOpenAI(azure_endpoint=cfg.base_url, api_key=key, api_version=cfg.azure_api_version, **common)
            else:
                self._client = openai.AsyncOpenAI(base_url=cfg.base_url, api_key=key, **common)
        return self._client

    @property
    def available(self) -> bool:
        """Has credentials (used by the model router to skip unconfigured providers)."""
        return bool(self.cfg.api_key) or self.cfg.auth in ("none", "gcp_adc", "azure_ad")

    @property
    def provider_info(self) -> dict[str, Any]:
        return {"provider": self.provider, "protocol": "openai", "base_url": self.cfg.base_url, "default_model": self.cfg.model,
                "auth": self.cfg.auth, "label": self.cfg.label}

    @staticmethod
    def _normalize(e: Exception) -> LlmFailure:
        import openai

        msg = str(e)
        if isinstance(e, LlmFailure):
            return e
        if isinstance(e, openai.RateLimitError):
            return LlmFailure(msg, "RATE_LIMIT")
        if isinstance(e, openai.APITimeoutError):
            return LlmFailure(msg, "TIMEOUT")
        if isinstance(e, openai.APIConnectionError):
            return LlmFailure(msg, "CONNECTION")
        if isinstance(e, openai.AuthenticationError | openai.PermissionDeniedError):
            return LlmFailure(msg, "AUTH")
        if isinstance(e, openai.BadRequestError):
            low = msg.lower()
            if "context" in low and ("length" in low or "window" in low or "too long" in low or "maximum" in low):
                return LlmFailure(msg, "CONTEXT_WINDOW_EXCEEDED")
            return LlmFailure(msg, "BAD_REQUEST")
        if isinstance(e, openai.InternalServerError):
            return LlmFailure(msg, "SERVER")
        if isinstance(e, openai.APIStatusError):
            return LlmFailure(msg, "SERVER" if getattr(e, "status_code", 0) >= 500 else "BAD_REQUEST")
        return LlmFailure(msg, "UNKNOWN")

    async def stream(self, options: GenerateOptions) -> AsyncIterator[StreamChunk]:
        cfg = self.cfg
        body: dict[str, Any] = {
            "model": options.model or cfg.model,
            "messages": [_to_wire(m, cfg.echo_reasoning) for m in options.messages],
            "stream": True,
        }
        if cfg.include_usage:
            body["stream_options"] = {"include_usage": True}
        if options.tools:
            body["tools"] = [
                {"type": "function", "function": {"name": t.name, "description": t.description, "parameters": t.parameters}}
                for t in options.tools
            ]
            body["tool_choice"] = options.tool_choice
        temp = options.temperature if options.temperature is not None else cfg.temperature
        if temp is not None:
            body["temperature"] = temp
        mt = options.max_tokens or cfg.max_tokens
        if mt:
            body[self._mt_param] = mt
        if cfg.extra_body:
            body["extra_body"] = cfg.extra_body
        try:
            try:
                stream = await self.client.chat.completions.create(**body)
            except Exception as e:  # noqa: BLE001
                if "max_completion_tokens" in str(e) and "max_tokens" in body:  # reasoning models (o-series, gpt-5)
                    body["max_completion_tokens"] = body.pop("max_tokens")
                    self._mt_param = "max_completion_tokens"
                    stream = await self.client.chat.completions.create(**body)
                else:
                    raise
            async for chunk in stream:
                usage = getattr(chunk, "usage", None)
                if usage is not None:
                    u = usage.model_dump() if hasattr(usage, "model_dump") else dict(usage)
                    yield StreamChunk(
                        type="usage",
                        usage={
                            "input_tokens": int(u.get("prompt_tokens") or 0),
                            "output_tokens": int(u.get("completion_tokens") or 0),
                            "cached_tokens": int(u.get("prompt_cache_hit_tokens") or 0),
                        },
                    )
                for choice in chunk.choices or []:
                    delta = choice.delta
                    if delta is not None:
                        rc = getattr(delta, "reasoning_content", None)
                        if rc is None and getattr(delta, "model_extra", None):
                            rc = delta.model_extra.get("reasoning_content")
                        if rc:
                            yield StreamChunk(type="reasoning-delta", text=rc)
                        if delta.content:
                            yield StreamChunk(type="text-delta", text=delta.content)
                        for tc in delta.tool_calls or []:
                            fn = tc.function
                            yield StreamChunk(
                                type="tool-call-delta",
                                index=tc.index or 0,
                                id=tc.id,
                                name=fn.name if fn else None,
                                arguments_delta=(fn.arguments or "") if fn else "",
                            )
                    if choice.finish_reason:
                        yield StreamChunk(type="finish", finish_reason=choice.finish_reason)
        except LlmFailure:
            raise
        except Exception as e:  # noqa: BLE001
            raise self._normalize(e) from e

    def embed_sync(self, texts: list[str], model: str) -> list[list[float]]:
        """Embeddings through the same OpenAI-compatible endpoint (sync client; used by the knowledge base)."""
        import openai

        cli = openai.OpenAI(base_url=self.cfg.base_url, api_key=self.cfg.api_key, timeout=self.cfg.timeout_s, max_retries=1)
        out: list[list[float]] = []
        for i in range(0, len(texts), 64):
            res = cli.embeddings.create(model=model, input=texts[i : i + 64])
            out.extend(d.embedding for d in res.data)
        return out

    async def list_models(self) -> list[str]:
        try:
            page = await self.client.models.list()
            return sorted(m.id for m in page.data)
        except Exception as e:  # noqa: BLE001
            raise self._normalize(e) from e


class OpenAICompatPlugin(Plugin):
    name = "llm.openai"
    inject = ("llm",)
    description = "OpenAI-compatible chat adapter (DeepSeek default; also OpenAI/Azure/Ollama/vLLM)."

    class Config(BaseModel):
        default: str = "deepseek"
        providers: dict[str, ProviderConfig] = Field(
            default_factory=lambda: {"deepseek": ProviderConfig(api_key="")}
        )

    def apply(self, ctx: Context, config: Config) -> None:
        svc: LlmService = ctx.llm
        for name, pcfg in config.providers.items():
            ctx.track(svc.register(name, OpenAICompatAdapter(name, pcfg), default=(name == config.default)))


def dumps_args(obj: Any) -> str:
    return json.dumps(obj, default=str)
