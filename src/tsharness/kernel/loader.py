"""Loader: compose a running harness from a profile (bundles of plugin rows) plus patches.

Layering (same idea as DeepSeek Harness' profile bundles + cordis.patch.yml):

1. profile  -> list of bundle names (``profiles/<name>.yaml`` or built-in ``tsharness/bundles/<name>.yaml``)
2. bundles  -> ordered plugin rows ``{id, use, config, disabled}``
3. project config ``tsh.yaml`` ``patch:`` rows, then ``--patch`` files / overrides, merged by row ``id``
   (config is deep-merged; a row with an unknown id is appended and must carry ``use``)
4. rows are applied when every service in their ``inject`` exists (load order follows requirements)
"""

from __future__ import annotations

import importlib
import importlib.metadata as md
import logging
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from pydantic import BaseModel, ValidationError

from tsharness.kernel.config import deep_merge, load_yaml, substitute_env
from tsharness.kernel.context import Context
from tsharness.kernel.errors import ConfigError, PluginLoadError
from tsharness.kernel.plugin import Plugin, as_plugin

log = logging.getLogger("tsharness.loader")

ENTRY_POINT_GROUP = "tsharness.plugins"
BUILTIN_BUNDLES = Path(__file__).resolve().parent.parent / "bundles"
BUILTIN_PROFILES = Path(__file__).resolve().parent.parent / "profiles"


@dataclass
class Row:
    id: str
    use: str
    config: dict[str, Any] = field(default_factory=dict)
    disabled: bool = False
    bundle: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {"id": self.id, "use": self.use, "config": self.config, "disabled": self.disabled, "bundle": self.bundle}


@dataclass
class LoadedPlugin:
    row: Row
    plugin: Plugin
    scope: Context
    config: Any


def discover_entry_points() -> dict[str, str]:
    """Third-party plugins: ``[project.entry-points."tsharness.plugins"] name = "module:attr"``."""
    out: dict[str, str] = {}
    try:
        for ep in md.entry_points(group=ENTRY_POINT_GROUP):
            out[ep.name] = ep.value
    except Exception:  # pragma: no cover
        log.exception("entry point discovery failed")
    return out


def resolve_use(use: str) -> Any:
    """``module:attr`` or ``ep:<entry point name>``."""
    if use.startswith("ep:"):
        name = use[3:]
        eps = discover_entry_points()
        if name not in eps:
            raise PluginLoadError(f"entry point '{name}' not found in group {ENTRY_POINT_GROUP}")
        use = eps[name]
    if ":" not in use:
        raise PluginLoadError(f"invalid plugin reference '{use}' (expected 'module:attr')")
    mod_name, attr = use.split(":", 1)
    try:
        mod = importlib.import_module(mod_name)
    except Exception as e:  # noqa: BLE001
        raise PluginLoadError(f"cannot import {mod_name}: {e}") from e
    try:
        return getattr(mod, attr)
    except AttributeError as e:
        raise PluginLoadError(f"{mod_name} has no attribute {attr}") from e


def _bundle_path(name: str, search: list[Path]) -> Path:
    for base in [*search, BUILTIN_BUNDLES]:
        p = base / f"{name}.yaml"
        if p.exists():
            return p
    raise ConfigError(f"bundle '{name}' not found (searched {[str(s) for s in [*search, BUILTIN_BUNDLES]]})")


def _profile_path(name: str, search: list[Path]) -> Path:
    for base in [*search, BUILTIN_PROFILES]:
        p = base / f"{name}.yaml"
        if p.exists():
            return p
    raise ConfigError(f"profile '{name}' not found")


def compose_rows(
    profile: str | dict[str, Any],
    *,
    patches: list[dict[str, Any] | list[dict[str, Any]]] = (),  # type: ignore[assignment]
    search: list[Path] | None = None,
) -> tuple[list[Row], dict[str, Any]]:
    """Return (rows, profile_dict) after applying bundles and patches."""
    search = search or []
    prof = profile if isinstance(profile, dict) else load_yaml(_profile_path(profile, search))
    rows: dict[str, Row] = {}
    order: list[str] = []
    for bundle in prof.get("bundles", []):
        data = load_yaml(_bundle_path(bundle, search))
        for r in data.get("plugins", []):
            if r["id"] in rows:
                raise ConfigError(f"duplicate plugin row id '{r['id']}' (bundle {bundle})")
            rows[r["id"]] = Row(
                id=r["id"], use=r["use"], config=r.get("config") or {}, disabled=bool(r.get("disabled")), bundle=bundle
            )
            order.append(r["id"])
    all_patches: list[dict[str, Any]] = list(prof.get("patch", []) or [])
    for p in patches:
        all_patches.extend(p if isinstance(p, list) else p.get("patch", []) if "patch" in p else [p])
    for p in all_patches:
        rid = p.get("id")
        if not rid:
            raise ConfigError(f"patch row without id: {p}")
        if p.get("if_exists") and rid not in rows:  # e.g. UI settings for a plugin the profile no longer has
            continue
        if rid in rows:
            row = rows[rid]
            if "use" in p:
                row.use = p["use"]
            if "config" in p:
                row.config = deep_merge(row.config, p.get("config") or {})
            if "disabled" in p:
                row.disabled = bool(p["disabled"])
        else:
            if "use" not in p:
                raise ConfigError(f"patch adds new row '{rid}' but has no 'use'")
            rows[rid] = Row(id=rid, use=p["use"], config=p.get("config") or {}, disabled=bool(p.get("disabled")), bundle="patch")
            order.append(rid)
    return [rows[i] for i in order], prof


class Loader:
    def __init__(self, ctx: Context) -> None:
        self.ctx = ctx
        self.loaded: dict[str, LoadedPlugin] = {}
        self.failed: dict[str, str] = {}
        self.skipped: dict[str, str] = {}

    def _validate_config(self, plugin: Plugin, row: Row) -> Any:
        raw = substitute_env(row.config, strict=False)
        Cfg = getattr(plugin, "Config", None)
        if Cfg is None:
            return raw
        try:
            return Cfg.model_validate(raw) if issubclass(Cfg, BaseModel) else raw
        except ValidationError as e:
            raise ConfigError(f"invalid config for plugin '{row.id}':\n{e}") from e

    def load_rows(self, rows: list[Row], *, strict: bool = True) -> None:
        pending: list[tuple[Row, Plugin]] = []
        for row in rows:
            if row.disabled:
                self.skipped[row.id] = "disabled"
                continue
            try:
                pending.append((row, as_plugin(resolve_use(row.use))))
            except Exception as e:  # noqa: BLE001
                if strict:
                    raise
                self.failed[row.id] = str(e)
                log.warning("plugin %s failed to import: %s", row.id, e)

        # apply in dependency order: repeat passes until no progress. Optional services delay a plugin only while
        # another pending plugin declares it ``provides`` them (a final relaxed pass breaks cycles).
        progress, relaxed = True, False
        while pending and (progress or not relaxed):
            if not progress:
                relaxed = True
            progress = False
            for item in list(pending):
                row, plug = item
                missing = [k for k in getattr(plug, "inject", ()) if not self.ctx.has(k)]
                if missing:
                    continue
                if not relaxed:
                    others = {p for r, o in pending if o is not plug for p in getattr(o, "provides", ())}
                    if any(k in others and not self.ctx.has(k) for k in getattr(plug, "optional", ())):
                        continue
                pending.remove(item)
                progress = True
                self._apply(row, plug, strict=strict)
        for row, plug in pending:
            missing = [k for k in getattr(plug, "inject", ()) if not self.ctx.has(k)]
            msg = f"unsatisfied inject {missing}"
            if strict:
                raise PluginLoadError(f"plugin '{row.id}' cannot load: {msg}")
            self.failed[row.id] = msg

    def _apply(self, row: Row, plug: Plugin, *, strict: bool) -> None:
        scope = self.ctx.fork(row.id)
        try:
            cfg = self._validate_config(plug, row)
            plug.apply(scope, cfg)
        except Exception as e:  # noqa: BLE001
            scope.dispose()
            if strict:
                if isinstance(e, (ConfigError, PluginLoadError)):
                    raise
                raise PluginLoadError(f"plugin '{row.id}' failed in apply(): {e}") from e
            self.failed[row.id] = str(e)
            log.warning("plugin %s failed: %s", row.id, e)
            return
        self.loaded[row.id] = LoadedPlugin(row=row, plugin=plug, scope=scope, config=cfg)
        log.debug("loaded plugin %s", row.id)

    def unload(self, row_id: str) -> None:
        lp = self.loaded.pop(row_id, None)
        if lp:
            lp.scope.dispose()

    def unload_all(self) -> None:
        for rid in reversed(list(self.loaded)):
            self.unload(rid)
