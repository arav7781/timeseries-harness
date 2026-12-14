"""Models API: add / test / remove model providers and pin a model per task, from the web UI.

A saved model is registered on ``ctx.llm`` at once (no restart) and written to ``<home>/settings.yaml`` as an
``llm.openai`` / ``llm.anthropic`` patch row, so the next start (and the CLI) sees the same thing. Keys go to
``<home>/secrets.env`` and are never returned.
"""

from __future__ import annotations

import asyncio
import time
from typing import Any
from urllib.parse import urlparse

from fastapi import Body, FastAPI, HTTPException

from tsharness.connectors.catalog import check_values, driver_status
from tsharness.interfaces.settings import NAME_RE, SettingsStore
from tsharness.kernel.config import SECRETS, substitute_env
from tsharness.llm.base import GenerateOptions, LlmAdapter, LlmFailure, Message, assemble
from tsharness.llm.catalog import build_llm_config, llm_catalog, llm_provider, requires_for

PROBE_TIMEOUT_S = 45
HOST_PROVIDER = [("anthropic.com", "anthropic"), ("api.openai.com", "openai"), ("generativelanguage.googleapis", "google_gemini"),
                 ("aiplatform.googleapis", "vertex_ai"), ("openai.azure.com", "azure_openai"), ("azure.com", "azure_openai"),
                 ("api.mistral.ai", "mistral"), ("api.x.ai", "xai"), ("deepseek.com", "deepseek"), ("openrouter.ai", "openrouter"),
                 ("groq.com", "groq"), ("cerebras.ai", "cerebras"), ("together", "together"), ("fireworks.ai", "fireworks"),
                 ("serving-endpoints", "databricks_serving"), (":11434", "ollama"), (":1234", "lmstudio"), (":4000", "litellm")]
HINTS = {
    "AUTH": "The key was rejected or is missing: check it was created for this provider (and region / resource).",
    "MISSING_DRIVER": None,  # the message says what to install
    "CONNECTION": "Could not reach the endpoint: check the URL, VPN, proxy or firewall.",
    "TIMEOUT": "No answer in time: the endpoint may be overloaded or unreachable from here.",
    "RATE_LIMIT": "Rate limited or out of credit: check the plan, quota or billing of this key.",
    "BAD_REQUEST": "The endpoint refused the request: the model id may not exist here (use Fetch models) or a setting is not supported.",
    "SERVER": "The provider had an internal error: try again shortly.",
    "REFUSAL": "The model declined the test prompt.",
}


def make_adapter(name: str, protocol: str, cfg: dict[str, Any]) -> LlmAdapter:
    cfg = substitute_env(cfg, strict=False)
    if protocol == "anthropic":
        from tsharness.llm.anthropic_native import AnthropicAdapter, AnthropicConfig

        return AnthropicAdapter(name, AnthropicConfig(**cfg))
    from tsharness.llm.openai_compat import OpenAICompatAdapter, ProviderConfig

    return OpenAICompatAdapter(name, ProviderConfig(**cfg))


def guess_provider(info: dict[str, Any]) -> str:
    if info.get("protocol") == "anthropic":
        return "anthropic"
    if info.get("provider") == "scripted":
        return "scripted"
    url = str(info.get("base_url") or "")
    for needle, pid in HOST_PROVIDER:
        if needle in url:
            return pid
    return "custom"


def fail(e: BaseException) -> dict[str, Any]:
    code = e.code if isinstance(e, LlmFailure) else ("TIMEOUT" if isinstance(e, asyncio.TimeoutError | TimeoutError) else "UNKNOWN")
    msg = SECRETS.redact(str(e) or type(e).__name__)
    if code == "TIMEOUT" and not str(e):
        msg = f"No answer within {PROBE_TIMEOUT_S} s."
    return {"ok": False, "code": code, "error": msg[:600], "hint": HINTS.get(code)}


async def probe(adapter: LlmAdapter, model: str | None) -> dict[str, Any]:
    """List the endpoint's models (when it can) and send one tiny prompt; report latency and speed."""
    out: dict[str, Any] = {"ok": False, "model": model or adapter.default_model}
    cfg = getattr(adapter, "cfg", None)
    if (getattr(adapter, "provider_info", {}) or {}).get("protocol") == "anthropic" and cfg is not None:
        adapter = type(adapter)(adapter.provider, cfg.model_copy(update={"effort": "low"}))  # type: ignore[call-arg]
    try:
        out["models"] = (await asyncio.wait_for(adapter.list_models(), 15))[:400]
    except Exception as e:  # noqa: BLE001 - some endpoints have no /models; the chat test decides
        out["models"], out["models_error"] = [], fail(e)["error"]
    t0 = time.perf_counter()
    first: list[float] = []

    def on_chunk(ch: Any) -> None:
        if ch.type in ("text-delta", "reasoning-delta") and not first:
            first.append(time.perf_counter())

    try:
        msg = await asyncio.wait_for(assemble(adapter.stream(GenerateOptions(
            messages=[Message(role="system", content="You are a connectivity check. Reply with one short sentence."),
                      Message(role="user", content="Say hello and name the model you are.")],
            model=model, max_tokens=1024)), on_chunk), PROBE_TIMEOUT_S)
    except Exception as e:  # noqa: BLE001
        return {**out, **fail(e)}
    dt = time.perf_counter() - t0
    toks = int(msg.usage.get("output_tokens") or 0)
    return {**out, "ok": True, "reply": (msg.text or msg.reasoning or "").strip()[:240], "latency_ms": round(dt * 1000),
            "first_token_ms": round((first[0] - t0) * 1000) if first else None, "usage": msg.usage,
            "tokens_per_s": round(toks / dt, 1) if toks and dt > 0 else None}


def register_llm_routes(app: FastAPI, h: Any, ok: Any, store: SettingsStore) -> None:
    ctx = h.ctx
    llm = ctx.llm if ctx.has("llm") else None
    ui_pins = store.llm_pins()
    base_pins = {k: v for k, v in (llm.pins.items() if llm else []) if ui_pins.get(k) != v}  # from tsh.yaml / bundles

    def svc() -> Any:
        if llm is None:
            raise HTTPException(409, "the llm.core plugin is disabled")
        return llm

    def _spec_values(body: dict[str, Any]) -> tuple[dict[str, Any], dict[str, Any]]:
        try:
            spec = llm_provider(str(body.get("provider") or ""))
        except Exception as e:  # noqa: BLE001
            raise HTTPException(404, str(e)) from e
        values = store.resolve_llm_values(body.get("name"), spec["id"], dict(body.get("values") or {}))
        errs = check_values(spec, values)
        if errs:
            raise HTTPException(422, "; ".join(errs))
        return spec, values

    def _summary(name: str, adapter: LlmAdapter) -> dict[str, Any]:
        info = dict(getattr(adapter, "provider_info", {}) or {})
        ui = store.masked_llm(name)
        pid = ui["provider"] if ui else guess_provider(info)
        try:
            spec = llm_provider(pid)
        except Exception:  # noqa: BLE001
            spec = {"label": "Scripted (offline demo)" if pid == "scripted" else pid, "protocol": info.get("protocol", "openai")}
        base = str(info.get("base_url") or "")
        host = urlparse(base).netloc or base
        out = {"name": name, "provider": pid, "label": info.get("label") or spec.get("label"), "protocol": info.get("protocol", spec.get("protocol")),
               "model": adapter.default_model, "host": SECRETS.redact(host), "auth": info.get("auth", "api_key"),
               "available": bool(getattr(adapter, "available", True)), "source": "ui" if ui else "project",
               "is_default_route": svc().default_route == name}
        if ui:
            out.update(values=ui["values"], secrets_set=ui["secrets_set"], updated=ui["updated"])
        if pid not in ("scripted",) and not out["available"]:
            st = driver_status({"requires": requires_for(spec, (ui or {}).get("values") or {})}) if "fields" in spec else {"installed": True}
            out["why"] = (f"driver missing: {st['install']}" if not st["installed"] else "no key set")
        return out

    def _routing() -> dict[str, Any]:
        s = svc()
        return {"pins": dict(s.pins), "ui_pins": store.llm_pins(), "default": s.pins.get("*"),
                "tasks": [{"task": t, "pinned": s.pins.get(t), "chain": s.task_routes.get(t) or ([] if t != "default" else []),
                           "resolved": s.route_for(t)} for t in s.tasks()],
                "default_route": s.default_route, "usage": dict(s.resolutions)}

    # ---- catalog ---------------------------------------------------------------------------------------------------
    @app.get("/api/settings/llm/providers")
    def llm_providers() -> Any:
        cat = llm_catalog()
        groups: list[str] = []
        for p in cat:
            if p["group"] not in groups:
                groups.append(p["group"])
        return ok({"providers": cat, "groups": groups})

    # ---- configured models + routing ----------------------------------------------------------------------------------
    @app.get("/api/settings/llm")
    def llm_list() -> Any:
        s = svc()
        models = [_summary(n, a) for n, a in s.routes().items()]
        models.sort(key=lambda m: (m["source"] != "ui", m["name"]))
        return ok({"models": models, **_routing()})

    @app.post("/api/settings/llm/test")
    async def llm_test_draft(body: dict[str, Any] = Body(...)) -> Any:  # noqa: B008
        spec, values = _spec_values(body)
        try:
            adapter = make_adapter("draft", spec["protocol"], build_llm_config(spec, values))
        except Exception as e:  # noqa: BLE001
            return ok(fail(e))
        return ok(await probe(adapter, values.get("model") or None))

    @app.post("/api/settings/llm/fetch-models")
    async def llm_fetch_draft(body: dict[str, Any] = Body(...)) -> Any:  # noqa: B008
        """List what an unsaved endpoint serves (the form's "Fetch models")."""
        spec = llm_provider(str(body.get("provider") or ""))
        values = store.resolve_llm_values(body.get("name"), spec["id"], dict(body.get("values") or {}))
        values.setdefault("model", "x")
        try:
            adapter = make_adapter("draft", spec["protocol"], build_llm_config(spec, {**values, "model": values.get("model") or "x"}))
            return ok({"ok": True, "models": (await asyncio.wait_for(adapter.list_models(), 20))[:400]})
        except Exception as e:  # noqa: BLE001
            return ok(fail(e))

    @app.post("/api/settings/llm")
    def llm_save(body: dict[str, Any] = Body(...)) -> Any:  # noqa: B008
        s = svc()
        name = str(body.get("name") or "").strip()
        if not NAME_RE.match(name):
            raise HTTPException(422, "name: 2-40 characters, lowercase letters, digits and single underscores, starting with a letter")
        if name in s.routes() and name not in store.llm_models():
            raise HTTPException(409, f"'{name}' is defined in tsh.yaml or a bundle; edit it there or pick another name")
        if body.get("create") and name in store.llm_models():
            raise HTTPException(409, f"a model named '{name}' already exists")
        spec, _ = _spec_values(body)
        saved = store.save_llm(name, spec["id"], dict(body.get("values") or {}))
        s.replace(name, make_adapter(name, spec["protocol"], saved["config"]))  # live: the agent can use it right away
        if body.get("make_default"):
            _pin({"*": f"{name}:{saved['config'].get('model')}" if saved["config"].get("model") else name})
        return ok({"saved": True, "model": _summary(name, s.routes()[name]), **_routing()})

    @app.delete("/api/settings/llm/{name}")
    def llm_delete(name: str) -> Any:
        s = svc()
        if name not in store.llm_models():
            if name in s.routes():
                raise HTTPException(409, f"'{name}' is defined in tsh.yaml or a bundle; remove it there")
            raise HTTPException(404, f"no model '{name}'")
        store.delete_llm(name)
        s.unregister(name)
        s.set_pins({**base_pins, **store.llm_pins()})
        return ok({"deleted": name, **_routing()})

    @app.post("/api/settings/llm/{name}/test")
    async def llm_test_saved(name: str, body: dict[str, Any] | None = Body(None)) -> Any:  # noqa: B008
        a = svc().routes().get(name)
        if a is None:
            raise HTTPException(404, f"no model '{name}'")
        return ok(await probe(a, (body or {}).get("model") or None))

    @app.get("/api/settings/llm/{name}/models")
    async def llm_models_of(name: str) -> Any:
        a = svc().routes().get(name)
        if a is None:
            raise HTTPException(404, f"no model '{name}'")
        try:
            return ok({"ok": True, "models": (await asyncio.wait_for(a.list_models(), 20))[:400]})
        except Exception as e:  # noqa: BLE001
            return ok(fail(e))

    def _pin(changes: dict[str, Any]) -> dict[str, str]:
        s = svc()
        pins = store.llm_pins()
        for task, ref in changes.items():
            if ref:
                route = str(ref).split(":", 1)[0]
                if route not in s.routes():
                    raise HTTPException(404, f"no model '{route}'")
                pins[str(task)] = str(ref)
            else:
                pins.pop(str(task), None)
        pins = store.set_llm_pins(pins)
        s.set_pins({**base_pins, **pins})
        return pins

    @app.post("/api/settings/llm/pins")
    def llm_pins(body: dict[str, Any] = Body(...)) -> Any:  # noqa: B008
        """``{"pins": {"*": "claude:claude-opus-5-5", "extract": "groq", "narrate": null}}`` (null = automatic)."""
        _pin(dict(body.get("pins") or {}))
        return ok(_routing())
