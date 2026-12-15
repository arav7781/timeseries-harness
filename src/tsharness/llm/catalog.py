"""Model-provider catalog for Settings → Models (and ``tsh llm``): what each provider needs and how a filled form becomes
an ``llm.openai`` / ``llm.anthropic`` provider entry.

Like the data-source catalog it is data: the web UI renders every form from it, and a plugin can add a provider with
``register_llm_provider({...})``. Anything that speaks the OpenAI chat-completions protocol works through the
"Custom" tile even when it is not listed.
"""

from __future__ import annotations

import importlib
from typing import Any

from tsharness.connectors.catalog import F, driver_status
from tsharness.kernel.errors import ConfigError

KEY = F("api_key", "API key", secret=True, required=True)
EFFORT = [("low", "Low: fastest, cheapest"), ("medium", "Medium"), ("high", "High (recommended for planning)"),
          ("xhigh", "Extra high: newest models"), ("max", "Max: hardest problems")]


def _model(default: str, suggest: list[str], help: str = "") -> dict[str, Any]:
    f = F("model", "Model", required=True, default=default or None, placeholder=suggest[0] if suggest else "",
          help=help or "Pick one or type any id the provider serves; “Fetch models” lists them.")
    f["type"] = "model"
    f["suggest"] = suggest
    return f


def _base(default: str, *, required: bool = False, advanced: bool = True, help: str = "") -> dict[str, Any]:
    return F("base_url", "Base URL", required=required, default=default or None, placeholder=default, advanced=advanced,
             help=help or "Only change this for a proxy or a regional endpoint.")


MAX_TOKENS = F("max_tokens", "Max output tokens", type="number", advanced=True, placeholder="8192")

LLM_PROVIDERS: list[dict[str, Any]] = [
    # ---------------------------------------------------------------------------------------------- model labs
    {"id": "anthropic", "protocol": "anthropic", "label": "Anthropic Claude", "group": "Model labs", "color": "#d97757", "mark": "An",
     "summary": "Claude through the native Messages API: adaptive thinking, tool use, prompt caching.",
     "requires": [["anthropic", "uv pip install anthropic"]], "keys_url": "https://console.anthropic.com/settings/keys",
     "fields": [
         F("auth", "Sign-in", type="select", required=True, default="api_key",
           options=[("api_key", "API key"), ("environment", "This machine (ANTHROPIC_API_KEY or `ant auth login`)")]),
         {**KEY, "auth": ["api_key"]},
         _model("claude-opus-5-5", ["claude-opus-5-5", "claude-sonnet-5-5", "claude-haiku-5-5", "claude-fable-5-2"]),
         F("effort", "Effort", type="select", default="high", options=EFFORT,
           help="How hard Claude thinks per step. Lower is faster and cheaper."),
         F("base_url", "Base URL", advanced=True, placeholder="https://api.anthropic.com", help="Only for a gateway in front of the Anthropic API."),
         F("max_tokens", "Max output tokens", type="number", advanced=True, placeholder="32000"),
         F("refusal_fallbacks", "Refusal fallback", type="select", default="on", advanced=True,
           options=[("on", "On: if Claude declines, a fallback model answers"), ("off", "Off")]),
     ]},
    {"id": "openai", "protocol": "openai", "label": "OpenAI", "group": "Model labs", "color": "#10a37f", "mark": "AI",
     "summary": "GPT models on the OpenAI platform.", "keys_url": "https://platform.openai.com/api-keys",
     "fields": [KEY, _model("gpt-5", ["gpt-5", "gpt-5-mini", "gpt-4.1", "gpt-4o-mini"]), _base("https://api.openai.com/v1"), MAX_TOKENS]},
    {"id": "google_gemini", "protocol": "openai", "label": "Google Gemini", "group": "Model labs", "color": "#4f8df7", "mark": "Ge",
     "summary": "Gemini with an AI Studio key (OpenAI-compatible endpoint).", "keys_url": "https://aistudio.google.com/apikey",
     "fields": [KEY, _model("gemini-2.5-flash", ["gemini-2.5-flash", "gemini-2.5-pro", "gemini-2.5-flash-lite"]),
                _base("https://generativelanguage.googleapis.com/v1beta/openai/"), MAX_TOKENS]},
    {"id": "mistral", "protocol": "openai", "label": "Mistral AI", "group": "Model labs", "color": "#fa520f", "mark": "Mi",
     "summary": "Mistral Large, Medium and Small (La Plateforme).", "keys_url": "https://console.mistral.ai/api-keys",
     "fields": [KEY, _model("mistral-large-latest", ["mistral-large-latest", "mistral-medium-latest", "mistral-small-latest"]),
                _base("https://api.mistral.ai/v1"), MAX_TOKENS]},
    {"id": "xai", "protocol": "openai", "label": "xAI Grok", "group": "Model labs", "color": "#e5e5e5", "mark": "xA",
     "summary": "Grok models on the xAI API.", "keys_url": "https://console.x.ai",
     "fields": [KEY, _model("grok-4", ["grok-4", "grok-3-mini"]), _base("https://api.x.ai/v1"), MAX_TOKENS]},
    {"id": "deepseek", "protocol": "openai", "label": "DeepSeek", "group": "Model labs", "color": "#4d6bfe", "mark": "DS",
     "summary": "DeepSeek chat and reasoner models.", "keys_url": "https://platform.deepseek.com/api_keys",
     "fields": [KEY, _model("deepseek-chat", ["deepseek-chat", "deepseek-reasoner"]), _base("https://api.deepseek.com"), MAX_TOKENS]},
    # ---------------------------------------------------------------------------------------------- cloud platforms
    {"id": "azure_openai", "protocol": "openai", "label": "Azure OpenAI", "group": "Cloud platforms", "color": "#0089d6", "mark": "Az", "brand": "adls",
     "summary": "Your own deployments in Azure OpenAI / Azure AI Foundry.",
     "requires_by_auth": {"azure_ad": [["azure.identity", "uv pip install azure-identity"]]},
     "fields": [
         F("endpoint", "Endpoint", required=True, placeholder="https://my-resource.openai.azure.com", help="Keys and Endpoint page of the resource"),
         F("auth", "Sign-in", type="select", required=True, default="api_key",
           options=[("api_key", "API key"), ("azure_ad", "Entra ID (az login, managed identity, service principal)")]),
         {**KEY, "auth": ["api_key"]},
         _model("", ["gpt-5", "gpt-4.1", "gpt-4o-mini"], help="The deployment name (not the model family)."),
         F("api_version", "API version", default="2024-10-21", advanced=True, placeholder="2024-10-21"),
         MAX_TOKENS,
     ]},
    {"id": "vertex_ai", "protocol": "openai", "label": "Google Vertex AI", "group": "Cloud platforms", "color": "#4285f4", "mark": "Vx",
     "summary": "Gemini and partner models in your GCP project, signed in with Application Default Credentials.",
     "requires": [["google.auth", "uv pip install google-auth"]],
     "fields": [
         F("project", "Project ID", required=True, placeholder="my-gcp-project"),
         F("location", "Location", default="global", placeholder="global", help="global, or a region such as us-central1"),
         _model("google/gemini-2.5-flash", ["google/gemini-2.5-flash", "google/gemini-2.5-pro"],
                help="Vertex model id with its publisher, e.g. google/gemini-2.5-flash."),
         MAX_TOKENS,
     ]},
    {"id": "databricks_serving", "protocol": "openai", "label": "Databricks Model Serving", "group": "Cloud platforms", "color": "#ff4f33",
     "mark": "Db", "brand": "databricks", "summary": "Foundation-model and custom serving endpoints in your workspace.",
     "fields": [
         F("host", "Workspace URL", required=True, placeholder="https://adb-1234567890123456.7.azuredatabricks.net"),
         F("api_key", "Access token", secret=True, required=True, help="A personal access token or service-principal token"),
         _model("databricks-meta-llama-3-3-70b-instruct", ["databricks-meta-llama-3-3-70b-instruct", "databricks-gpt-oss-120b",
                                                            "databricks-claude-sonnet-4-5"], help="The serving endpoint name."),
         MAX_TOKENS,
     ]},
    # ---------------------------------------------------------------------------------------------- routers & fast inference
    {"id": "openrouter", "protocol": "openai", "label": "OpenRouter", "group": "Routers & fast inference", "color": "#8b8bff", "mark": "OR",
     "summary": "One key for hundreds of models, with automatic provider failover.", "keys_url": "https://openrouter.ai/keys",
     "fields": [KEY, _model("openrouter/auto", ["openrouter/auto", "anthropic/claude-opus-5.5", "openai/gpt-5", "google/gemini-2.5-flash",
                                                "deepseek/deepseek-chat"]), _base("https://openrouter.ai/api/v1"), MAX_TOKENS]},
    {"id": "groq", "protocol": "openai", "label": "Groq", "group": "Routers & fast inference", "color": "#f55036", "mark": "Gq",
     "summary": "Very fast inference for open-weight models.", "keys_url": "https://console.groq.com/keys",
     "fields": [KEY, _model("openai/gpt-oss-120b", ["openai/gpt-oss-120b", "llama-3.3-70b-versatile", "qwen/qwen3-32b"]),
                _base("https://api.groq.com/openai/v1"), MAX_TOKENS]},
    {"id": "cerebras", "protocol": "openai", "label": "Cerebras", "group": "Routers & fast inference", "color": "#f05a28", "mark": "Cb",
     "summary": "Wafer-scale inference: thousands of tokens per second.", "keys_url": "https://cloud.cerebras.ai",
     "fields": [KEY, _model("gpt-oss-120b", ["gpt-oss-120b", "llama-3.3-70b", "qwen-3-32b"]), _base("https://api.cerebras.ai/v1"), MAX_TOKENS]},
    {"id": "together", "protocol": "openai", "label": "Together AI", "group": "Routers & fast inference", "color": "#0f6fff", "mark": "To",
     "summary": "Open-weight models (Llama, Qwen, DeepSeek) on serverless endpoints.", "keys_url": "https://api.together.ai/settings/api-keys",
     "fields": [KEY, _model("meta-llama/Llama-3.3-70B-Instruct-Turbo", ["meta-llama/Llama-3.3-70B-Instruct-Turbo", "deepseek-ai/DeepSeek-V3",
                                                                         "Qwen/Qwen2.5-72B-Instruct-Turbo"]),
                _base("https://api.together.xyz/v1"), MAX_TOKENS]},
    {"id": "fireworks", "protocol": "openai", "label": "Fireworks AI", "group": "Routers & fast inference", "color": "#6720ff", "mark": "Fw",
     "summary": "Fast serverless open models and fine-tunes.", "keys_url": "https://fireworks.ai/account/api-keys",
     "fields": [KEY, _model("accounts/fireworks/models/llama-v3p3-70b-instruct", ["accounts/fireworks/models/llama-v3p3-70b-instruct",
                                                                                  "accounts/fireworks/models/deepseek-v3"]),
                _base("https://api.fireworks.ai/inference/v1"), MAX_TOKENS]},
    {"id": "litellm", "protocol": "openai", "label": "LiteLLM proxy", "group": "Routers & fast inference", "color": "#7c8cff", "mark": "LL",
     "summary": "Your company gateway: Bedrock, Vertex, Azure, Cohere and 100+ providers behind one key.",
     "fields": [_base("http://localhost:4000/v1", required=True, advanced=False, help="The proxy's address"),
                F("api_key", "Virtual key", secret=True, help="Leave blank if the proxy needs no key"),
                _model("", ["gpt-4o-mini", "bedrock/anthropic.claude-sonnet", "vertex_ai/gemini-2.5-flash"],
                       help="A model name configured on the proxy."), MAX_TOKENS]},
    # ---------------------------------------------------------------------------------------------- self-hosted
    {"id": "ollama", "protocol": "openai", "label": "Ollama", "group": "Self-hosted", "color": "#d6d6d6", "mark": "Ol",
     "summary": "Models on this machine or your network, no data leaves it.",
     "fields": [_base("http://localhost:11434/v1", required=True, advanced=False, help="Where Ollama listens"),
                _model("qwen3:14b", ["qwen3:14b", "llama3.3", "gpt-oss:20b", "deepseek-r1:14b"]), MAX_TOKENS]},
    {"id": "vllm", "protocol": "openai", "label": "vLLM / TGI", "group": "Self-hosted", "color": "#30a2ff", "mark": "vL",
     "summary": "Your own GPU servers running vLLM, TGI or SGLang.",
     "fields": [_base("http://localhost:8000/v1", required=True, advanced=False, help="The server's /v1 address"),
                F("api_key", "API key", secret=True, help="Only if the server was started with --api-key"),
                _model("", ["meta-llama/Llama-3.3-70B-Instruct", "Qwen/Qwen3-32B"]), MAX_TOKENS]},
    {"id": "lmstudio", "protocol": "openai", "label": "LM Studio", "group": "Self-hosted", "color": "#a78bfa", "mark": "LM",
     "summary": "Desktop models served by LM Studio's local server.",
     "fields": [_base("http://localhost:1234/v1", required=True, advanced=False), _model("", ["qwen/qwen3-14b"]), MAX_TOKENS]},
    {"id": "custom", "protocol": "openai", "label": "Any OpenAI-compatible API", "group": "Self-hosted", "color": "#8a8a8a", "mark": "{}",
     "summary": "Any endpoint that speaks /v1/chat/completions: an internal gateway, a new provider, a fine-tune.",
     "fields": [_base("", required=True, advanced=False, help="The endpoint's base URL, usually ending in /v1"),
                F("api_key", "API key", secret=True, help="Leave blank if none is needed"),
                _model("", []), MAX_TOKENS,
                F("temperature", "Temperature", type="number", advanced=True, placeholder="model default")]},
]


def register_llm_provider(spec: dict[str, Any]) -> None:
    LLM_PROVIDERS[:] = [p for p in LLM_PROVIDERS if p["id"] != spec["id"]] + [spec]


def llm_provider(pid: str) -> dict[str, Any]:
    for p in LLM_PROVIDERS:
        if p["id"] == pid:
            return p
    raise ConfigError(f"unknown model provider '{pid}' (available: {', '.join(p['id'] for p in LLM_PROVIDERS)})", code="UNKNOWN_PROVIDER")


def llm_catalog() -> list[dict[str, Any]]:
    importlib.invalidate_caches()  # a driver installed while the server runs is found without a restart
    return [{**p, "driver": driver_status(p)} for p in LLM_PROVIDERS]


def plugin_for(spec: dict[str, Any]) -> str:
    return "llm.anthropic" if spec["protocol"] == "anthropic" else "llm.openai"


def _num(v: Any) -> Any:
    try:
        return int(v) if float(v).is_integer() else float(v)
    except (TypeError, ValueError):
        return None


def build_llm_config(spec: dict[str, Any], values: dict[str, Any]) -> dict[str, Any]:
    """Form values -> a provider entry for ``llm.openai`` / ``llm.anthropic``. Secrets may be ``${env:…}`` references."""
    from tsharness.connectors.catalog import active_fields

    keys = {f["key"] for f in active_fields(spec, values)}
    v = {k: (x.strip() if isinstance(x, str) else x) for k, x in values.items() if k in keys and x not in (None, "")}
    pid = spec["id"]
    out: dict[str, Any] = {"model": v.get("model", ""), "label": spec["label"]}
    if v.get("max_tokens") is not None and _num(v["max_tokens"]):
        out["max_tokens"] = int(_num(v["max_tokens"]))
    if pid == "openai":
        out["max_tokens_param"] = "max_completion_tokens"
    if spec["protocol"] == "anthropic":
        out["auth"] = v.get("auth") or "api_key"
        if out["auth"] == "api_key":
            out["api_key"] = v.get("api_key", "")
        if v.get("base_url"):
            out["base_url"] = v["base_url"]
        if v.get("effort"):
            out["effort"] = v["effort"]
        if v.get("refusal_fallbacks"):
            out["refusal_fallbacks"] = v["refusal_fallbacks"] != "off"
        return out
    # OpenAI-compatible
    if pid == "azure_openai":
        out.update(base_url=v["endpoint"].rstrip("/"), azure_api_version=v.get("api_version") or "2024-10-21",
                   auth=v.get("auth") or "api_key")
        if out["auth"] == "api_key":
            out["api_key"] = v.get("api_key", "")
        return out
    if pid == "vertex_ai":
        loc = v.get("location") or "global"
        host = "aiplatform.googleapis.com" if loc == "global" else f"{loc}-aiplatform.googleapis.com"
        out.update(base_url=f"https://{host}/v1/projects/{v['project']}/locations/{loc}/endpoints/openapi", auth="gcp_adc")
        return out
    if pid == "databricks_serving":
        host = v["host"].rstrip("/")
        out.update(base_url=(host if host.startswith("http") else "https://" + host) + "/serving-endpoints", api_key=v.get("api_key", ""))
        return out
    base = v.get("base_url") or next((f.get("default") for f in spec["fields"] if f["key"] == "base_url"), "") or ""
    out["base_url"] = base
    if v.get("api_key"):
        out["api_key"] = v["api_key"]
    if not any(f["key"] == "api_key" and f.get("required") for f in spec["fields"]) and not v.get("api_key"):
        out["auth"] = "none"
    if v.get("temperature") is not None and _num(v["temperature"]) is not None:
        out["temperature"] = float(_num(v["temperature"]))
    return out


def requires_for(spec: dict[str, Any], values: dict[str, Any]) -> list[list[str]]:
    auth = values.get("auth") or next((f.get("default") for f in spec["fields"] if f["key"] == "auth"), None)
    return list(spec.get("requires", [])) + list((spec.get("requires_by_auth") or {}).get(auth, []))
