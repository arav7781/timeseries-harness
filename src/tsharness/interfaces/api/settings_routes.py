"""Settings API: data connections (add / test / browse / preview / validate / remove), plugin switches, plugin settings
(a form generated from each plugin's ``Config`` model) and a restart button. Models live in ``llm_routes``.

Secrets go in ``<home>/secrets.env`` and are never sent back: responses carry ``••••`` and a ``secrets_set`` list.
Connection tests run in a worker thread with a timeout so an unreachable endpoint cannot hang the UI.
"""

from __future__ import annotations

import concurrent.futures as cf
import contextlib
import os
import sys
import threading
from pathlib import Path
from typing import Any

from fastapi import Body, FastAPI, HTTPException, Request
from pydantic import BaseModel, ValidationError

from tsharness.connectors.catalog import build_config, catalog, check_values, provider
from tsharness.data.validate import column_profile, suggest_mapping, validate_source
from tsharness.interfaces.settings import MASK, NAME_RE, REF_RE, SECRET_NAME_RE, SettingsStore
from tsharness.kernel.config import SECRETS, deep_merge, substitute_env
from tsharness.kernel.errors import MissingExtra
from tsharness.tools._common import records

_POOL = cf.ThreadPoolExecutor(max_workers=4, thread_name_prefix="settings")
TIMEOUT_S = 30
PROVIDER_FOR_KIND = {"adls": "adls", "delta": "delta", "databricks": "databricks", "snowflake": "snowflake", "bigquery": "bigquery",
                     "athena": "athena", "postgres": "postgres", "mysql": "mysql", "mssql": "mssql", "synapse": "mssql",
                     "redshift": "redshift"}


def explain(e: BaseException) -> dict[str, Any]:
    """An exception -> a short message and a hint a planner can act on (secrets redacted)."""
    msg = SECRETS.redact(f"{type(e).__name__}: {e}")
    low = msg.lower()
    hint = None
    if isinstance(e, MissingExtra):
        hint = "Install the driver, then restart: " + str(e).split("Install it with:")[-1].strip()
    elif isinstance(e, cf.TimeoutError | TimeoutError):
        msg, hint = f"No answer within {TIMEOUT_S} s.", "Check the host / account name and that this machine can reach it (VPN, firewall, private endpoint)."
    elif any(k in low for k in ("could not resolve", "name or service not known", "nodename nor servname", "getaddrinfo", "no such host")):
        hint = "The host or storage account name does not resolve: check the spelling and your network."
    elif any(k in low for k in ("authenticationfailed", "invalid credentials", "signature", "401", "unauthorized", "password authentication failed")):
        hint = "Credentials were rejected: re-enter the key / SAS / secret (a SAS may have expired)."
    elif any(k in low for k in ("authorizationpermissionmismatch", "authorizationfailure", "403", "forbidden", "permission")):
        hint = "Signed in, but not allowed: grant 'Storage Blob Data Reader' (Contributor for write-back) on the container, or widen the SAS permissions."
    elif any(k in low for k in ("credentialunavailable", "defaultazurecredential", "az login", "managedidentity", "failed to get token")):
        hint = "No Azure identity is available here: run `az login` on this machine, or choose account key / SAS / service principal."
    elif any(k in low for k in ("containernotfound", "not found", "no such file", "does not exist")):
        hint = "The container, folder or table was not found: check the names (they are case-sensitive)."
    return {"ok": False, "error": msg[:600], "hint": hint}


MANAGED_IN = {"connectors": "connections", "llm.openai": "models", "llm.anthropic": "models", "llm.core": "models",
              "llm.router": "models", "scheduler": "schedules"}


def _config_model(plug: Any) -> Any:
    Cfg = getattr(plug, "Config", None) if plug is not None else None
    if not (isinstance(Cfg, type) and issubclass(Cfg, BaseModel)) or not Cfg.model_fields:
        return None
    return Cfg


def _mask(obj: Any, key: str = "") -> Any:
    """Config for display: secret-looking fields that are not ``${env:…}`` references become ••••, and any known secret
    value inside a string is redacted."""
    if isinstance(obj, dict):
        return {k: _mask(v, str(k)) for k, v in obj.items()}
    if isinstance(obj, list):
        return [_mask(v, key) for v in obj]
    if isinstance(obj, str):
        if key and SECRET_NAME_RE.search(key) and obj and not REF_RE.match(obj) and "${env:" not in obj:
            return MASK
        return SECRETS.redact(obj)
    return obj


def _run(fn: Any, *a: Any, timeout: float = TIMEOUT_S, **kw: Any) -> Any:
    return _POOL.submit(fn, *a, **kw).result(timeout=timeout)


def register_settings_routes(app: FastAPI, h: Any, ok: Any) -> SettingsStore:
    ctx = h.ctx
    store = SettingsStore(h.home)
    startup_switches = store.plugin_switches()  # what the running process was started with
    startup_cfg = {pid: store.plugin_config(pid) for pid in store.load()["plugin_config"]}
    project_dir = Path(ctx.state.get("project_dir") or ".")

    def svc() -> Any:
        if not ctx.has("connectors"):
            raise HTTPException(409, "the connectors plugin is disabled")
        return ctx.connectors

    def _resolve_roots(cfg: dict[str, Any]) -> dict[str, Any]:
        if cfg.get("kind") in ("files", "delta") and "root" in cfg:
            r = str(cfg["root"])
            if "://" not in r and not r.startswith(("/", "${", "~")):
                cfg["root"] = str((project_dir / r).resolve())
        return cfg

    def _spec_values(body: dict[str, Any]) -> tuple[dict[str, Any], dict[str, Any]]:
        spec = provider(str(body.get("provider") or ""))
        values = store.resolve_values(body.get("name"), spec["id"], dict(body.get("values") or {}))
        errs = check_values(spec, values)
        if errs:
            raise HTTPException(422, "; ".join(errs))
        return spec, values

    def _connection_summary(name: str) -> dict[str, Any]:
        s = svc()
        cfg = s.config_of(name) or {}
        if s.is_open(name) and len(cfg) <= 1:
            cfg = {**s.get(name).config, **cfg}
        ui = store.masked(name)
        kind = cfg.get("kind", "?")
        out = {"name": name, "kind": kind, "source": "ui" if ui else "project", "connected": s.is_open(name),
               "provider": ui["provider"] if ui else PROVIDER_FOR_KIND.get(kind, "local" if kind == "files" else kind)}
        if ui:
            out.update(values=ui["values"], secrets_set=ui["secrets_set"], updated=ui["updated"])
        else:
            out["values"] = {k: v for k, v in cfg.items() if k != "kind" and not any(t in k.lower() for t in ("key", "secret", "token", "password"))
                             and not isinstance(v, dict)}
        out["capabilities"] = s.capabilities(kind)
        out["where"] = _where(kind, cfg)
        return out

    def _where(kind: str, cfg: dict[str, Any]) -> str:
        if kind == "adls":
            return f"{cfg.get('account_name', '?')} / {cfg.get('container', '')}{('/' + cfg['path']) if cfg.get('path') else ''}"
        if "root" in cfg:
            r = str(cfg["root"])
            try:
                return str(Path(r).relative_to(project_dir)) if r.startswith("/") else r
            except ValueError:
                return r
        for k in ("server_hostname", "account", "host", "project", "s3_staging_dir", "url", "path"):
            if cfg.get(k):
                return str(cfg[k]) + (f" / {cfg['database']}" if cfg.get("database") else "")
        return kind

    # ---- catalog ---------------------------------------------------------------------------------------------------
    @app.get("/api/settings/providers")
    def providers() -> Any:
        cat = catalog()
        groups: list[str] = []
        for p in cat:
            if p["group"] not in groups:
                groups.append(p["group"])
        return ok({"providers": cat, "groups": groups, "kinds": svc().kinds()})

    # ---- connections -----------------------------------------------------------------------------------------------
    @app.get("/api/settings/connections")
    def connections() -> Any:
        return ok({"connections": [_connection_summary(n) for n in svc().names()]})

    @app.post("/api/settings/connections/test")
    def test_draft(body: dict[str, Any] = Body(...)) -> Any:  # noqa: B008
        """Test an unsaved form: build a throw-away connector, check it, list a few objects."""
        spec, values = _spec_values(body)
        cfg = _resolve_roots(build_config(spec, values))
        kind = cfg.pop("kind")

        def go() -> dict[str, Any]:
            c = svc().create("draft", kind, **cfg)
            try:
                res = c.test()
                objs = c.list_objects(None, 60) if res.get("ok", True) else []
                return {**res, "ok": bool(res.get("ok", True)), "objects": objs}
            finally:
                c.close()

        try:
            return ok(_run(go))
        except Exception as e:  # noqa: BLE001
            return ok(explain(e))

    @app.post("/api/settings/connections")
    def save(body: dict[str, Any] = Body(...)) -> Any:  # noqa: B008
        name = str(body.get("name") or "").strip()
        if not NAME_RE.match(name):
            raise HTTPException(422, "name: 2-40 characters, lowercase letters, digits and single underscores, starting with a letter")
        s = svc()
        if name in s.names() and name not in store.connections():
            raise HTTPException(409, f"'{name}' is defined in tsh.yaml; edit it there or pick another name")
        if body.get("create") and name in store.connections():
            raise HTTPException(409, f"a connection named '{name}' already exists")
        spec, _ = _spec_values(body)
        saved = store.save_connection(name, spec["id"], dict(body.get("values") or {}))
        cfg = _resolve_roots(dict(saved["config"]))
        kind = cfg.pop("kind")
        s.configure(name, kind, **cfg)  # live: the agent can use it right away
        return ok({"saved": True, "connection": _connection_summary(name)})

    @app.delete("/api/settings/connections/{name}")
    def delete(name: str) -> Any:
        if name not in store.connections():
            if name in svc().names():
                raise HTTPException(409, f"'{name}' is defined in tsh.yaml; remove it there")
            raise HTTPException(404, f"no connection '{name}'")
        store.delete_connection(name)
        svc().remove(name)
        return ok({"deleted": name})

    @app.post("/api/settings/connections/{name}/test")
    def test_saved(name: str) -> Any:
        def go() -> dict[str, Any]:
            c = svc().get(name)
            res = c.test()
            return {**res, "ok": bool(res.get("ok", True))}

        try:
            return ok(_run(go))
        except Exception as e:  # noqa: BLE001
            cfg = svc().config_of(name)
            if cfg:  # rebuild on next use (credentials may change)
                svc().configure(name, cfg.pop("kind"), **cfg)
            return ok(explain(e))

    @app.get("/api/settings/connections/{name}/browse")
    def browse(name: str, prefix: str | None = None) -> Any:
        try:
            return ok({"ok": True, "prefix": prefix or "", "objects": _run(lambda: svc().get(name).list_objects(prefix or None, 300))})
        except Exception as e:  # noqa: BLE001
            return ok(explain(e))

    @app.post("/api/settings/connections/{name}/preview")
    def preview(name: str, body: dict[str, Any] = Body(...)) -> Any:  # noqa: B008
        obj = str(body.get("object") or "")

        def go() -> dict[str, Any]:
            c = svc().get(name)
            desc: dict[str, Any] = {}
            with contextlib.suppress(Exception):  # preview still works from the rows
                desc = c.describe(obj)
            df = c.read(obj, limit=int(body.get("limit") or 5000))
            return {"ok": True, "object": obj, "format": desc.get("format"), "rows_total": desc.get("rows"),
                    "partition_columns": desc.get("partition_columns") or [], "version": desc.get("version"),
                    "rows_read": len(df), "columns": column_profile(df), "sample": records(df, 25), "mapping": suggest_mapping(df)}

        try:
            return ok(_run(go, timeout=120))
        except Exception as e:  # noqa: BLE001
            return ok(explain(e))

    @app.post("/api/settings/connections/{name}/validate")
    def validate(name: str, body: dict[str, Any] = Body(...)) -> Any:  # noqa: B008
        obj = str(body.get("object") or "")

        def go() -> dict[str, Any]:
            df = svc().get(name).read(obj, limit=int(body.get("limit") or 200_000))
            return {"ok": True, "object": obj, **validate_source(df, body.get("mapping") or {})}

        try:
            return ok(_run(go, timeout=300))
        except Exception as e:  # noqa: BLE001
            return ok(explain(e))

    # ---- plugins ---------------------------------------------------------------------------------------------------
    def _plugin_meta() -> list[dict[str, Any]]:
        from tsharness.kernel.loader import resolve_use
        from tsharness.kernel.plugin import as_plugin

        switches = store.plugin_switches()
        out = []
        for r in h.rows:
            lp = h.loader.loaded.get(r.id)
            plug = lp.plugin if lp else None
            if plug is None:
                try:
                    plug = as_plugin(resolve_use(r.use))
                except Exception:  # noqa: BLE001
                    plug = None
            running = lp is not None
            failed = h.loader.failed.get(r.id)
            want = switches.get(r.id, not r.disabled)
            cfg_pending = store.plugin_config(r.id) != startup_cfg.get(r.id, {})
            out.append({"id": r.id, "bundle": r.bundle, "running": running, "failed": failed, "enabled": want,
                        "locked": r.bundle == "base" or r.id == "connectors",
                        "pending": (not failed) and (want != running or (cfg_pending and want)),
                        "config_pending": cfg_pending, "configurable": _config_model(plug) is not None,
                        "managed_in": MANAGED_IN.get(r.id),
                        "provides": list(getattr(plug, "provides", ()) or ()), "inject": list(getattr(plug, "inject", ()) or ()),
                        "description": getattr(plug, "description", "") or "",
                        "tools": _tools_of(lp) if running else []})
        return out

    def _tools_of(lp: Any) -> list[str]:
        stack = getattr(getattr(lp.scope, "_scope", None), "_stack", [])
        return sorted(d.label[5:] for d in stack if str(getattr(d, "label", "")).startswith("tool:"))

    def _cascade(meta: list[dict[str, Any]], want: dict[str, bool]) -> dict[str, bool]:
        """Turning a plugin off also turns off plugins that need a service only it provides (and so on)."""
        on = {m["id"] for m in meta if want.get(m["id"], m["enabled"])}
        changed = True
        while changed:
            changed = False
            provided = {s for m in meta if m["id"] in on for s in m["provides"]}
            for m in meta:
                if m["id"] in on and any(k not in provided and any(k in x["provides"] for x in meta) for k in m["inject"]):
                    on.discard(m["id"])
                    changed = True
        return {m["id"]: m["id"] in on for m in meta}

    # ---- plugin settings: a form from the plugin's Config model -------------------------------------------------------
    def _row(pid: str) -> Any:
        for r in h.rows:
            if r.id == pid:
                return r
        raise HTTPException(404, f"unknown plugin '{pid}'")

    def _plug(row: Any) -> Any:
        lp = h.loader.loaded.get(row.id)
        if lp:
            return lp.plugin
        from tsharness.kernel.loader import resolve_use
        from tsharness.kernel.plugin import as_plugin

        try:
            return as_plugin(resolve_use(row.use))
        except Exception:  # noqa: BLE001
            return None

    @app.get("/api/settings/plugins/{pid}/config")
    def plugin_config(pid: str) -> Any:
        row = _row(pid)
        plug = _plug(row)
        Cfg = _config_model(plug)
        if Cfg is None:
            return ok({"id": pid, "schema": None, "values": {}, "overrides": {}})
        saved = store.plugin_config(pid)
        current = deep_merge(row.config or {}, saved)
        schema = Cfg.model_json_schema()
        return ok({"id": pid, "description": getattr(plug, "description", ""), "schema": schema, "values": _mask(current),
                   "overrides": sorted(saved), "pending": saved != startup_cfg.get(pid, {}), "managed_in": MANAGED_IN.get(pid)})

    @app.post("/api/settings/plugins/{pid}/config")
    def set_plugin_config(pid: str, body: dict[str, Any] = Body(...)) -> Any:  # noqa: B008
        """``{"values": {field: value | null}}``: null removes the override (the profile's value applies again)."""
        row = _row(pid)
        Cfg = _config_model(_plug(row))
        if Cfg is None:
            raise HTTPException(409, f"'{pid}' has no settings")
        values = dict(body.get("values") or {})
        props = set(Cfg.model_json_schema().get("properties") or {})
        unknown = sorted(set(values) - props)
        if unknown:
            raise HTTPException(422, f"unknown setting(s) for {pid}: {', '.join(unknown)}")
        trial = deep_merge(deep_merge(row.config or {}, store.plugin_config(pid)), {k: v for k, v in values.items() if v is not None})
        for k, v in values.items():
            if v in ("", MASK) and SECRET_NAME_RE.search(k):
                trial[k] = deep_merge(row.config or {}, store.plugin_config(pid)).get(k)
        try:
            Cfg.model_validate(substitute_env(trial, strict=False))
        except ValidationError as e:
            raise HTTPException(422, "; ".join(f"{'.'.join(str(x) for x in err['loc'])}: {err['msg']}" for err in e.errors()[:6])) from e
        store.set_plugin_config(pid, values)
        meta = _plugin_meta()
        return ok({"saved": True, "plugins": meta, "restart_required": any(m["pending"] for m in meta)})

    @app.post("/api/settings/restart")
    def restart(request: Request) -> Any:
        """Restart ``tsh serve`` in place (same command line) so plugin switches and settings apply. Needs the
        ``X-TSH-Action: restart`` header, which a cross-site form cannot send."""
        if request.headers.get("x-tsh-action") != "restart":
            raise HTTPException(400, "missing X-TSH-Action: restart header")

        def go() -> None:
            import time as _t

            _t.sleep(0.6)  # let the response reach the browser
            os.execv(sys.executable, [sys.executable, *sys.argv])

        threading.Thread(target=go, daemon=True).start()
        return ok({"restarting": True})

    @app.get("/api/settings/plugins")
    def plugins() -> Any:
        meta = _plugin_meta()
        return ok({"plugins": meta, "restart_required": any(m["pending"] for m in meta),
                   "tools_total": len(ctx.tools.all())})

    @app.post("/api/settings/plugins")
    def set_plugins(body: dict[str, Any] = Body(...)) -> Any:  # noqa: B008
        meta = _plugin_meta()
        byid = {m["id"]: m for m in meta}
        req = {str(k): bool(v) for k, v in (body.get("enabled") or {}).items()}
        for pid in req:
            if pid not in byid:
                raise HTTPException(404, f"unknown plugin '{pid}'")
            if byid[pid]["locked"] and not req[pid]:
                raise HTTPException(409, f"'{pid}' is part of the core and cannot be turned off")
        final = _cascade(meta, req)
        also_off = sorted(p for p, v in final.items() if not v and byid[p]["enabled"] and p not in req)
        if body.get("dry_run"):
            return ok({"also_disabled": also_off})
        changes = {p: v for p, v in final.items() if v != byid[p]["enabled"] or p in req}
        # back to how it runs now and not switched at start-up: the profile decides again (no leftover override)
        drop = {p for p, v in changes.items() if v == byid[p]["running"] and p not in startup_switches and not byid[p]["failed"]}
        store.set_plugins(changes, drop=drop)
        meta = _plugin_meta()
        return ok({"plugins": meta, "also_disabled": also_off, "restart_required": any(m["pending"] for m in meta)})

    from tsharness.interfaces.api.llm_routes import register_llm_routes

    register_llm_routes(app, h, ok, store)
    return store
