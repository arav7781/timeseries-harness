"""Harness: the composed, running plugin tree.

    h = Harness.load(".")                 # reads ./tsh.yaml (optional) and the profile it names
    await h.start()
    h.ctx.tools.all()                       # services by stable key
    await h.stop()
"""

from __future__ import annotations

import asyncio
import logging
import os
from pathlib import Path
from typing import Any

import yaml

from tsharness.kernel.config import deep_merge, load_yaml, substitute_env
from tsharness.kernel.context import Context
from tsharness.kernel.loader import Loader, Row, compose_rows

log = logging.getLogger("tsharness")

CONFIG_NAMES = ("tsh.yaml", "tsh.yml")


def load_env_files(paths: list[str], *, base: Path) -> list[str]:
    """Load dotenv-style files into os.environ (existing variables win). Values are never logged; secret-looking
    names are registered for redaction. Returns the variable names loaded."""
    from tsharness.kernel.config import _SECRET_NAME, SECRETS

    loaded: list[str] = []
    for raw in paths:
        p = Path(os.path.expanduser(str(raw)))
        if not p.is_absolute():
            p = base / p
        if not p.exists():
            log.warning("env file not found: %s", p)
            continue
        for line in p.read_text().splitlines():
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            k, v = line.split("=", 1)
            k = k.strip().removeprefix("export ").strip()
            v = v.strip().strip('"').strip("'")
            if k and k not in os.environ:
                os.environ[k] = v
                loaded.append(k)
            if _SECRET_NAME.search(k):
                SECRETS.add(os.environ.get(k, v))
    return loaded


class Harness:
    def __init__(self, ctx: Context, loader: Loader, rows: list[Row], profile: dict[str, Any], project: dict[str, Any]):
        self.ctx = ctx
        self.loader = loader
        self.rows = rows
        self.profile = profile
        self.project = project
        self._started = False

    # -- construction ---------------------------------------------------------------------------------
    @classmethod
    def load(
        cls,
        project_dir: str | Path | None = None,
        *,
        config_path: str | Path | None = None,
        profile: str | None = None,
        patches: list[dict[str, Any]] | None = None,
        overrides: dict[str, Any] | None = None,
        home: str | Path | None = None,
        strict: bool = True,
        ui_settings: bool = True,
    ) -> Harness:
        project_dir = Path(project_dir or os.getcwd()).resolve()
        project: dict[str, Any] = {}
        cfg_file: Path | None = Path(config_path) if config_path else None
        if cfg_file is None:
            for n in CONFIG_NAMES:
                if (project_dir / n).exists():
                    cfg_file = project_dir / n
                    break
        if cfg_file is not None:
            project = load_yaml(cfg_file) or {}
        if overrides:
            project = deep_merge(project, overrides)
        load_env_files(project.get("env_files") or [], base=project_dir)

        home_dir = Path(home or project.get("home") or (project_dir / ".tsh"))
        if not home_dir.is_absolute():
            home_dir = project_dir / home_dir

        prof_name = profile or os.environ.get("TSH_PROFILE") or project.get("profile", "default")
        search = [project_dir / "profiles", project_dir / ".tsh" / "profiles", project_dir / "bundles"]
        all_patches: list[dict[str, Any]] = []
        if project.get("patch"):
            all_patches.extend(project["patch"])
        if ui_settings:  # connections / plugin switches saved from the web UI (<home>/settings.yaml + secrets.env)
            if (home_dir / "secrets.env").exists():
                load_env_files([str(home_dir / "secrets.env")], base=home_dir)
            if (home_dir / "settings.yaml").exists():
                all_patches.extend((load_yaml(home_dir / "settings.yaml") or {}).get("patch") or [])
        for p in patches or []:
            all_patches.extend(p if isinstance(p, list) else [p])
        rows, prof = compose_rows(prof_name, patches=all_patches, search=search)

        ctx = Context()
        home_dir.mkdir(parents=True, exist_ok=True)
        ctx.state.update(
            project_dir=project_dir,
            home=home_dir,
            project=substitute_env(project, strict=False),
            profile_name=prof_name if isinstance(prof_name, str) else "inline",
        )
        loader = Loader(ctx)
        loader.load_rows(rows, strict=strict)
        h = cls(ctx, loader, rows, prof, project)
        ctx.provide("harness", h)
        return h

    # -- lifecycle ------------------------------------------------------------------------------------
    async def start(self) -> Harness:
        if not self._started:
            await self.ctx.events.serial("harness/start", self)
            self._started = True
        return self

    async def stop(self) -> None:
        if self._started:
            await self.ctx.events.emit("harness/stop", self)
            self._started = False
        self.loader.unload_all()

    def start_sync(self) -> Harness:
        return asyncio.run(self.start())

    # -- introspection ----------------------------------------------------------------------------------
    @property
    def home(self) -> Path:
        return self.ctx.state["home"]

    def dump_config(self) -> str:
        tree = {
            "profile": self.ctx.state.get("profile_name"),
            "home": str(self.home),
            "plugins": [
                {
                    **r.to_dict(),
                    "status": "loaded"
                    if r.id in self.loader.loaded
                    else ("disabled" if r.disabled else f"failed: {self.loader.failed.get(r.id, '?')}"),
                }
                for r in self.rows
            ],
            "services": self.ctx.services(),
        }
        from tsharness.kernel.config import SECRETS

        return SECRETS.redact(yaml.safe_dump(tree, sort_keys=False, default_flow_style=False))
