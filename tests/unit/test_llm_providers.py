"""Model providers: the catalog, routing pins, provider state through the session log, the native Claude adapter
(against a stand-in ``anthropic`` module, so no SDK or network is needed) and the settings store that the UI and
``tsh llm`` share."""

from __future__ import annotations

import asyncio
import json
import sys
import types
from types import SimpleNamespace

import pytest
import yaml

from tsharness.core.session.derive import derive_messages
from tsharness.core.session.log import Session, SessionMeta
from tsharness.interfaces.settings import MASK, SettingsStore
from tsharness.llm.anthropic_native import (
    AnthropicAdapter,
    AnthropicConfig,
    replayable,
    supports_adaptive,
    to_anthropic,
)
from tsharness.llm.base import (
    GenerateOptions,
    LlmFailure,
    LlmService,
    Message,
    StreamChunk,
    ToolCall,
    ToolSchema,
    assemble,
)
from tsharness.llm.catalog import build_llm_config, llm_catalog, llm_provider
from tsharness.llm.scripted import ScriptedAdapter


# ---------------------------------------------------------------------------------------------------------- catalog
def test_catalog_covers_major_providers_and_builds_configs():
    ids = {p["id"] for p in llm_catalog()}
    assert {"anthropic", "openai", "azure_openai", "google_gemini", "vertex_ai", "openrouter", "groq", "ollama", "custom"} <= ids
    for p in llm_catalog():
        assert p["protocol"] in ("openai", "anthropic") and p["fields"], p["id"]
        assert any(f["key"] == "model" for f in p["fields"]), p["id"]

    v = build_llm_config(llm_provider("vertex_ai"), {"project": "proj", "location": "us-central1", "model": "google/gemini-2.5-flash"})
    assert v["base_url"] == "https://us-central1-aiplatform.googleapis.com/v1/projects/proj/locations/us-central1/endpoints/openapi"
    assert v["auth"] == "gcp_adc"
    g = build_llm_config(llm_provider("vertex_ai"), {"project": "proj", "model": "google/gemini-2.5-flash"})
    assert g["base_url"].startswith("https://aiplatform.googleapis.com/v1/projects/proj/locations/global/")

    az = build_llm_config(llm_provider("azure_openai"), {"endpoint": "https://res.openai.azure.com/", "auth": "api_key", "api_key": "k",
                                                         "model": "gpt4o-prod"})
    assert az == {"model": "gpt4o-prod", "label": "Azure OpenAI", "base_url": "https://res.openai.azure.com", "azure_api_version": "2024-10-21",
                  "auth": "api_key", "api_key": "k"}
    ad = build_llm_config(llm_provider("azure_openai"), {"endpoint": "https://res.openai.azure.com", "auth": "azure_ad", "api_key": "ignored", "model": "d"})
    assert ad["auth"] == "azure_ad" and "api_key" not in ad

    ol = build_llm_config(llm_provider("ollama"), {"base_url": "http://localhost:11434/v1", "model": "qwen3:14b"})
    assert ol["auth"] == "none" and ol["base_url"] == "http://localhost:11434/v1"
    oa = build_llm_config(llm_provider("openai"), {"api_key": "k", "model": "gpt-5"})
    assert oa["base_url"] == "https://api.openai.com/v1" and oa["max_tokens_param"] == "max_completion_tokens"
    db = build_llm_config(llm_provider("databricks_serving"), {"host": "adb-1.2.azuredatabricks.net/", "api_key": "t", "model": "ep"})
    assert db["base_url"] == "https://adb-1.2.azuredatabricks.net/serving-endpoints"
    an = build_llm_config(llm_provider("anthropic"), {"auth": "environment", "api_key": "x", "model": "claude-opus-5-5", "effort": "medium",
                                                      "refusal_fallbacks": "off"})
    assert an["auth"] == "environment" and "api_key" not in an and an["effort"] == "medium" and an["refusal_fallbacks"] is False


# ---------------------------------------------------------------------------------------------------------- routing
def test_pins_override_task_routes_and_skip_unusable_models():
    svc = LlmService()
    a, b = ScriptedAdapter(), ScriptedAdapter()
    svc.register("a", a, default=True)
    svc.register("b", b)
    svc.set_task_routes({"default": ["a"], "reasoning": ["a:big", "b"]})
    assert svc.route_for("reasoning") == "a:big"
    svc.set_pins({"reasoning": "b:fast"})
    assert svc.route_for("reasoning") == "b:fast" and svc.route_for("default") == "a"
    svc.set_pins({"*": "b:x"})
    assert svc.route_for("extract") == "b:x" and svc.resolve(None) == (b, "x") and svc.resolve("task:reasoning") == (b, "x")
    b.available = False  # e.g. its key was removed: fall back to the routes
    assert svc.route_for("reasoning") == "a:big"
    # live replacement and removal (Settings → Models)
    c = ScriptedAdapter()
    off = svc.replace("b", c)
    assert svc.routes()["b"] is c
    off()
    assert svc.routes()["b"] is b
    assert svc.unregister("b") and "b" not in svc.routes() and not svc.unregister("b")
    assert "reasoning" in svc.tasks() and "*" not in svc.tasks()


# ---------------------------------------------------------------------------------------------------------- provider state
def test_provider_state_is_assembled_logged_and_replayed(tmp_path):
    async def chunks():
        yield StreamChunk(type="text-delta", text="hi")
        yield StreamChunk(type="provider-state", state={"protocol": "anthropic", "blocks": [{"type": "text", "text": "hi"}]})
        yield StreamChunk(type="finish", finish_reason="stop")

    msg = asyncio.run(assemble(chunks()))
    assert msg.text == "hi" and msg.provider_state["protocol"] == "anthropic"
    s = Session(SessionMeta(id="s1"), tmp_path / "s1.jsonl")
    s.append("user_message", {"text": "q"})
    s.append("assistant_message", {"text": "hi", "tool_calls": [], "provider_state": msg.provider_state})
    msgs = derive_messages(s, "sys")
    assert msgs[-1].provider_state == msg.provider_state


# ---------------------------------------------------------------------------------------------------------- message conversion
def test_to_anthropic_merges_turns_and_replays_blocks():
    thinking = {"type": "thinking", "thinking": "plan", "signature": "sig"}
    use = {"type": "tool_use", "id": "tu1", "name": "forecast", "input": {"h": 4}}
    msgs = [
        Message(role="system", content="You plan."),
        Message(role="user", content="go"),
        Message(role="assistant", content="", tool_calls=[ToolCall("tu1", "forecast", '{"h": 4}')],
                provider_state={"protocol": "anthropic", "blocks": [thinking, use]}),
        Message(role="tool", tool_call_id="tu1", content='{"ok": true}'),
        Message(role="user", content="[harness notice] be brief"),
        Message(role="assistant", content="done", tool_calls=[ToolCall("c2", "x", "{}")]),  # from another provider
        Message(role="tool", tool_call_id="c2", content="r"),
    ]
    system, out = to_anthropic(msgs)
    assert system == "You plan."
    assert [m["role"] for m in out] == ["user", "assistant", "user", "assistant", "user"]
    assert out[1]["content"] == [thinking, use]  # thinking blocks go back unchanged
    assert out[2]["content"][0] == {"type": "tool_result", "tool_use_id": "tu1", "content": '{"ok": true}'}
    assert out[2]["content"][1]["text"].startswith("[harness notice]")
    assert out[3]["content"][1] == {"type": "tool_use", "id": "c2", "name": "x", "input": {}}

    # after a mid-output refusal fallback only text survives before the last fallback block
    blocks = [{"type": "thinking", "thinking": "a", "signature": "s"}, {"type": "text", "text": "partial"},
              {"type": "tool_use", "id": "old", "name": "t", "input": {}}, {"type": "fallback", "from": {"model": "m1"}, "to": {"model": "m2"}},
              {"type": "thinking", "thinking": "b", "signature": "s2"}, {"type": "text", "text": "rest"}]
    assert [b["type"] for b in replayable(blocks)] == ["text", "fallback", "thinking", "text"]


# ---------------------------------------------------------------------------------------------------------- native adapter
class _Obj(SimpleNamespace):
    def model_dump(self, **kw):
        return {k: v for k, v in vars(self).items() if v is not None}


class _Stream:
    def __init__(self, events, final):
        self.events, self.final = events, final

    async def __aenter__(self):
        return self

    async def __aexit__(self, *a):
        return False

    def __aiter__(self):
        async def gen():
            for e in self.events:
                yield e
        return gen()

    async def get_final_message(self):
        return self.final


class _Pager:
    def __init__(self, ids):
        self.ids = ids

    def __aiter__(self):
        async def gen():
            for i in self.ids:
                yield SimpleNamespace(id=i)
        return gen()


def _fake_anthropic(script):
    mod = types.ModuleType("anthropic")
    calls: list[dict] = []

    class APIStatusError(Exception):
        def __init__(self, message, status_code=400):
            super().__init__(message)
            self.message, self.status_code = message, status_code

    class RateLimitError(APIStatusError):
        pass

    class BadRequestError(APIStatusError):
        pass

    class AsyncAnthropic:
        def __init__(self, **kw):
            self.kw = kw
            msgs = SimpleNamespace(stream=self._stream)
            self.messages, self.beta = msgs, SimpleNamespace(messages=msgs)
            self.models = SimpleNamespace(list=lambda: _Pager(["claude-haiku-5-5", "claude-opus-5-5"]))

        def _stream(self, **kw):
            calls.append(kw)
            step = script.pop(0)
            if isinstance(step, Exception):
                raise step
            return _Stream(*step)

    mod.AsyncAnthropic, mod.APIStatusError, mod.RateLimitError, mod.BadRequestError = AsyncAnthropic, APIStatusError, RateLimitError, BadRequestError
    return mod, calls


def _delta(kind, **kw):
    return SimpleNamespace(type="content_block_delta", delta=SimpleNamespace(type=kind, **kw))


def test_claude_adapter_streams_thinking_text_and_tool_calls(monkeypatch):
    final = _Obj(model="claude-opus-5-5", stop_reason="tool_use", stop_details=None,
                 usage=_Obj(input_tokens=100, output_tokens=40, cache_read_input_tokens=900, cache_creation_input_tokens=0),
                 content=[_Obj(type="thinking", thinking="Need data", signature="sig"), _Obj(type="text", text="Let me look."),
                          _Obj(type="tool_use", id="toolu_1", name="load_dataset", input={"source": "m5"})])
    events = [_delta("thinking_delta", thinking="Need data"), _delta("signature_delta", signature="sig"), _delta("text_delta", text="Let me look.")]
    mod, calls = _fake_anthropic([(events, final), RuntimeError("boom")])
    monkeypatch.setitem(sys.modules, "anthropic", mod)

    ad = AnthropicAdapter("claude", AnthropicConfig(api_key="k", model="claude-opus-5-5", effort="high"))
    assert ad.available
    opts = GenerateOptions(messages=[Message(role="system", content="sys"), Message(role="user", content="plan")],
                           tools=[ToolSchema("load_dataset", "Load data", {"type": "object", "properties": {"source": {"type": "string"}}})])
    msg = asyncio.run(assemble(ad.stream(opts)))
    assert msg.text == "Let me look." and msg.reasoning == "Need data" and msg.finish_reason == "tool_calls"
    assert [(c.id, c.name, json.loads(c.arguments)) for c in msg.tool_calls] == [("toolu_1", "load_dataset", {"source": "m5"})]
    assert msg.usage == {"input_tokens": 1000, "output_tokens": 40, "cached_tokens": 900}
    assert [b["type"] for b in msg.provider_state["blocks"]] == ["thinking", "text", "tool_use"]

    req = calls[0]
    assert req["model"] == "claude-opus-5-5" and req["system"] == "sys" and req["max_tokens"] == 32000
    assert req["thinking"]["type"] == "adaptive" and req["thinking"]["display"] == "summarized"
    assert req["thinking"]["block_binding"] == {"prefix_mismatch_behavior": "drop_block"}
    assert set(req["betas"]) == {"server-side-fallback-2026-07-01", "thinking-binding-controls-2026-08-01"}
    assert req["extra_body"] == {"output_config": {"effort": "high"}, "fallbacks": "default", "cache_control": {"type": "ephemeral"}}
    assert req["tools"][0]["input_schema"]["properties"]["source"] == {"type": "string"} and req["tools"][0]["eager_input_streaming"] is True
    assert "temperature" not in req

    with pytest.raises(LlmFailure) as ei:
        asyncio.run(assemble(ad.stream(opts)))
    assert ei.value.code == "UNKNOWN"
    assert asyncio.run(ad.list_models()) == ["claude-haiku-5-5", "claude-opus-5-5"]


def test_claude_adapter_refusal_gateways_and_old_models(monkeypatch):
    refused = _Obj(model="claude-opus-5-5", stop_reason="refusal", stop_details=SimpleNamespace(category="cyber"),
                   usage=_Obj(input_tokens=5, output_tokens=0), content=[])
    mod, calls = _fake_anthropic([([], refused)])
    monkeypatch.setitem(sys.modules, "anthropic", mod)
    ad = AnthropicAdapter("claude", AnthropicConfig(api_key="k"))
    with pytest.raises(LlmFailure) as ei:
        asyncio.run(assemble(ad.stream(GenerateOptions(messages=[Message(role="user", content="x")]))))
    assert ei.value.code == "REFUSAL" and "cyber" in str(ei.value) and not ei.value.retryable

    # behind a gateway: no beta features unless asked for; an older model gets no adaptive thinking or effort
    gw = AnthropicAdapter("gw", AnthropicConfig(api_key="k", base_url="https://gateway.internal", model="claude-haiku-4-5"))
    kw, betas = gw.build_request(GenerateOptions(messages=[Message(role="user", content="x")]))
    assert betas == [] and "thinking" not in kw and "extra_body" not in kw
    # forced final step: tools from earlier turns are declared, new calls are forbidden
    hist = [Message(role="user", content="q"), Message(role="assistant", tool_calls=[ToolCall("t1", "forecast", "{}")]),
            Message(role="tool", tool_call_id="t1", content="ok")]
    kw, _ = ad.build_request(GenerateOptions(messages=hist, tools=[], tool_choice="none"))
    assert kw["tools"][0]["name"] == "forecast" and kw["tool_choice"] == {"type": "none"}
    assert supports_adaptive("claude-sonnet-4-6") and supports_adaptive("claude-fable-5-2") and not supports_adaptive("claude-haiku-4-5")

    # no SDK: registered but unavailable, so the router skips it
    monkeypatch.setitem(sys.modules, "anthropic", None)
    monkeypatch.setattr("importlib.util.find_spec", lambda name: None)
    assert not AnthropicAdapter("c", AnthropicConfig(api_key="k")).available


# ---------------------------------------------------------------------------------------------------------- settings store
def test_settings_store_models_pins_and_plugin_config(tmp_path, monkeypatch):
    st = SettingsStore(tmp_path)
    st.save_llm("claude", "anthropic", {"auth": "api_key", "api_key": "sk-ant-secret-1", "model": "claude-opus-5-5"})
    st.save_llm("local", "ollama", {"base_url": "http://localhost:11434/v1", "model": "qwen3:14b"})
    st.set_llm_pins({"*": "local:qwen3:14b", "reasoning": "claude"})
    st.set_plugin_config("core.tools", {"policy": {"mode": "auto_approve"}})
    st.set_plugin_config("knowledge", {"api_key": "kb-secret-2"})
    text = (tmp_path / "settings.yaml").read_text()
    assert "sk-ant-secret-1" not in text and "kb-secret-2" not in text
    sec = (tmp_path / "secrets.env").read_text()
    assert "TSH_LLM_SECRET_CLAUDE__API_KEY" in sec and "TSH_CFG_SECRET_KNOWLEDGE__API_KEY" in sec
    patch = {r["id"]: r for r in yaml.safe_load(text)["patch"]}
    assert patch["llm.anthropic"]["config"]["providers"]["claude"]["api_key"] == "${env:TSH_LLM_SECRET_CLAUDE__API_KEY}"
    assert patch["llm.openai"]["config"]["providers"]["local"]["auth"] == "none"
    assert patch["llm.core"]["config"]["pins"] == {"*": "local:qwen3:14b", "reasoning": "claude"}
    assert patch["core.tools"]["config"] == {"policy": {"mode": "auto_approve"}}
    assert st.masked_llm("claude")["values"]["api_key"] == MASK
    # re-saving with the mask keeps the key; deleting a model drops its pins and its key
    st.save_llm("claude", "anthropic", {"auth": "api_key", "api_key": MASK, "model": "claude-sonnet-5-5"})
    assert "TSH_LLM_SECRET_CLAUDE__API_KEY" in (tmp_path / "secrets.env").read_text()
    assert st.delete_llm("claude") and st.llm_pins() == {"*": "local:qwen3:14b"}
    assert "TSH_LLM_SECRET_CLAUDE" not in (tmp_path / "secrets.env").read_text()
    st.set_plugin_config("core.tools", {"policy": None})
    assert "core.tools" not in st.load()["plugin_config"]


def test_saved_models_and_pins_load_at_startup(tmp_path):
    from tsharness.kernel.harness import Harness

    st = SettingsStore(tmp_path / ".tsh")
    st.save_llm("local", "ollama", {"base_url": "http://localhost:11434/v1", "model": "qwen3:14b"})
    st.set_llm_pins({"*": "local"})
    h = Harness.load(tmp_path, profile="minimal", patches=[{"id": "llm.scripted", "disabled": False}])
    svc = h.ctx.llm
    assert "local" in svc.routes() and svc.routes()["local"].cfg.auth == "none"
    assert svc.route_for("reasoning") == "local" and svc.resolve(None)[0] is svc.routes()["local"]
