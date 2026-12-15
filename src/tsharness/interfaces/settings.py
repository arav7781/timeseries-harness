"""Settings saved from the UI: data connections, model providers, model pins, plugin switches and plugin settings.

They live next to the harness state, never in ``tsh.yaml`` (which stays hand-written, comments intact):

* ``<home>/settings.yaml``  form values per connection, plugin switches, and the generated ``patch`` rows that
  ``Harness.load`` applies after ``tsh.yaml`` (connections are also registered live, no restart needed);
* ``<home>/secrets.env``    secret field values as ``TSH_SECRET_<CONNECTION>__<FIELD>=…`` (models:
  ``TSH_LLM_SECRET_<NAME>__<FIELD>``, plugin settings: ``TSH_CFG_SECRET_<PLUGIN>__<FIELD>``; mode 600). Config only
  holds ``${env:…}`` references and the API never returns a secret, only whether it is set.

Everything here is also reachable without the UI: the generated ``patch`` rows are ordinary tsh.yaml patch rows
(``tsh profile --dump-config`` shows the result) and ``tsh llm …`` edits the same file.
"""

from __future__ import annotations

import os
import re
import threading
import time
from pathlib import Path
from typing import Any

import yaml

from tsharness.connectors.catalog import build_config, provider, secret_keys
from tsharness.kernel.config import SECRETS
from tsharness.llm.catalog import build_llm_config, llm_provider, plugin_for

NAME_RE = re.compile(r"^[a-z](?!.*__)[a-z0-9_]{1,39}$")
REF_RE = re.compile(r"^\$\{env:([A-Z0-9_]+)\}$")
MASK = "••••••••"


class _NoAliases(yaml.SafeDumper):
    def ignore_aliases(self, data: Any) -> bool:
        return True


def env_var(conn: str, field: str) -> str:
    return f"TSH_SECRET_{conn}__{field}".upper()


def llm_env_var(name: str, field: str) -> str:
    return f"TSH_LLM_SECRET_{name}__{field}".upper()


def cfg_env_var(plugin_id: str, path: str) -> str:
    def clean(x: str) -> str:
        return re.sub(r"[^A-Z0-9]+", "_", x.upper()).strip("_")

    return f"TSH_CFG_SECRET_{clean(plugin_id)}__{clean(path)}"


SECRET_NAME_RE = re.compile(r"(^|_)(api_?key|secret|token|password|passwd|private_key|access_key|client_secret|webhook_url)$", re.I)


class SettingsStore:
    def __init__(self, home: str | Path):
        self.home = Path(home)
        self.file = self.home / "settings.yaml"
        self.secrets_file = self.home / "secrets.env"
        self._lock = threading.RLock()

    # --- persistence -------------------------------------------------------------------------------------------------
    def load(self) -> dict[str, Any]:
        data = (yaml.safe_load(self.file.read_text()) or {}) if self.file.exists() else {}
        data.setdefault("connections", {})
        data.setdefault("plugins", {})
        data.setdefault("llm", {})
        data["llm"].setdefault("models", {})
        data["llm"].setdefault("pins", {})
        data.setdefault("plugin_config", {})
        return data

    def _save(self, data: dict[str, Any]) -> None:
        data["patch"] = self._patch(data)
        self.home.mkdir(parents=True, exist_ok=True)
        head = ("# Written by the web UI (Settings). Applied after tsh.yaml at startup; edit in the UI or delete to reset.\n"
                "# Secret values are not here: they are in secrets.env next to this file.\n")
        tmp = self.file.with_suffix(".tmp")
        tmp.write_text(head + yaml.dump(data, Dumper=_NoAliases, sort_keys=False, allow_unicode=True))
        tmp.replace(self.file)

    @staticmethod
    def _patch(data: dict[str, Any]) -> list[dict[str, Any]]:
        rows: list[dict[str, Any]] = []
        conns = {n: c["config"] for n, c in data.get("connections", {}).items() if c.get("config")}
        if conns:
            rows.append({"id": "connectors", "if_exists": True, "config": {"connections": conns}})
        for pid, cfg in sorted((data.get("plugin_config") or {}).items()):
            if cfg:
                rows.append({"id": pid, "if_exists": True, "config": cfg})
        llm = data.get("llm") or {}
        by_plugin: dict[str, dict[str, Any]] = {}
        for name, m in sorted((llm.get("models") or {}).items()):
            if m.get("config"):
                by_plugin.setdefault(m.get("plugin") or "llm.openai", {})[name] = m["config"]
        for plug, provs in sorted(by_plugin.items()):
            rows.append({"id": plug, "if_exists": True, "config": {"providers": provs}})
        if llm.get("pins"):
            rows.append({"id": "llm.core", "if_exists": True, "config": {"pins": dict(llm["pins"])}})
        for pid, st in sorted(data.get("plugins", {}).items()):
            rows.append({"id": pid, "if_exists": True, "disabled": bool(st.get("disabled"))})
        return rows

    def _read_secrets(self) -> dict[str, str]:
        out: dict[str, str] = {}
        if self.secrets_file.exists():
            for line in self.secrets_file.read_text().splitlines():
                if "=" in line and not line.lstrip().startswith("#"):
                    k, v = line.split("=", 1)
                    out[k.strip()] = v.strip().strip('"')
        return out

    def _write_secrets(self, sec: dict[str, str]) -> None:
        self.home.mkdir(parents=True, exist_ok=True)
        body = "# Secrets saved from the web UI or `tsh llm` (connections, models, plugin settings). Keep this file private (.tsh/ is git-ignored).\n"
        body += "".join(f'{k}="{v}"\n' for k, v in sorted(sec.items()))
        tmp = self.secrets_file.with_suffix(".tmp")
        fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        with os.fdopen(fd, "w") as fh:
            fh.write(body)
        tmp.replace(self.secrets_file)
        os.chmod(self.secrets_file, 0o600)

    # --- connections -------------------------------------------------------------------------------------------------
    def connections(self) -> dict[str, dict[str, Any]]:
        return self.load()["connections"]

    def resolve_values(self, name: str | None, provider_id: str, values: dict[str, Any]) -> dict[str, Any]:
        """Fill blank secret fields from the saved connection (the UI never receives them back)."""
        spec = provider(provider_id)
        out = dict(values)
        saved = (self.connections().get(name or "") or {}).get("values", {}) if name else {}
        for k in secret_keys(spec):
            if out.get(k) in (None, "", MASK) and saved.get(k):
                m = REF_RE.match(str(saved[k]))
                out[k] = os.environ.get(m.group(1), "") if m else saved[k]
        return out

    def save_connection(self, name: str, provider_id: str, values: dict[str, Any]) -> dict[str, Any]:
        spec = provider(provider_id)
        with self._lock:
            data = self.load()
            prev = data["connections"].get(name, {})
            stored = {k: v for k, v in values.items() if v not in (None, "")}
            sec = self._read_secrets()
            for k in secret_keys(spec):
                var = env_var(name, k)
                val = values.get(k)
                if val in (None, "", MASK):
                    if (prev.get("values") or {}).get(k):
                        stored[k] = prev["values"][k]  # keep the saved secret
                    else:
                        stored.pop(k, None)
                        sec.pop(var, None)
                    continue
                val = str(val).strip().replace("\n", "")
                sec[var] = val
                os.environ[var] = val
                SECRETS.add(val)
                stored[k] = "${env:" + var + "}"
            for var in [v for v in sec if v.startswith(env_var(name, "")) and v[len(env_var(name, "")):].lower() not in secret_keys(spec)]:
                sec.pop(var)
            self._write_secrets(sec)
            cfg = build_config(spec, stored)
            data["connections"][name] = {"provider": provider_id, "values": stored, "config": cfg,
                                         "created": prev.get("created") or time.strftime("%Y-%m-%dT%H:%M:%S"),
                                         "updated": time.strftime("%Y-%m-%dT%H:%M:%S")}
            self._save(data)
            return data["connections"][name]

    def delete_connection(self, name: str) -> bool:
        with self._lock:
            data = self.load()
            if name not in data["connections"]:
                return False
            del data["connections"][name]
            prefix = env_var(name, "")
            sec = {k: v for k, v in self._read_secrets().items() if not k.startswith(prefix)}
            self._write_secrets(sec)
            self._save(data)
            return True

    def masked(self, name: str) -> dict[str, Any] | None:
        c = self.connections().get(name)
        if not c:
            return None
        spec = provider(c["provider"])
        vals = {k: (MASK if k in secret_keys(spec) else v) for k, v in c.get("values", {}).items()}
        return {"name": name, "provider": c["provider"], "values": vals, "secrets_set": sorted(k for k in c.get("values", {})
                if k in secret_keys(spec)), "created": c.get("created"), "updated": c.get("updated")}

    # --- model providers ---------------------------------------------------------------------------------------------
    def llm_models(self) -> dict[str, dict[str, Any]]:
        return self.load()["llm"]["models"]

    def llm_pins(self) -> dict[str, str]:
        return dict(self.load()["llm"]["pins"])

    def resolve_llm_values(self, name: str | None, provider_id: str, values: dict[str, Any]) -> dict[str, Any]:
        """Fill blank secret fields from the saved model (the UI never receives them back)."""
        spec = llm_provider(provider_id)
        out = dict(values)
        saved = (self.llm_models().get(name or "") or {}).get("values", {}) if name else {}
        for k in secret_keys(spec):
            if out.get(k) in (None, "", MASK) and saved.get(k):
                m = REF_RE.match(str(saved[k]))
                out[k] = os.environ.get(m.group(1), "") if m else saved[k]
        return out

    def save_llm(self, name: str, provider_id: str, values: dict[str, Any]) -> dict[str, Any]:
        spec = llm_provider(provider_id)
        with self._lock:
            data = self.load()
            prev = data["llm"]["models"].get(name, {})
            stored = {k: v for k, v in values.items() if v not in (None, "")}
            sec = self._read_secrets()
            for k in secret_keys(spec):
                var = llm_env_var(name, k)
                val = values.get(k)
                if val in (None, "", MASK):
                    if (prev.get("values") or {}).get(k):
                        stored[k] = prev["values"][k]  # keep the saved secret
                    else:
                        stored.pop(k, None)
                        sec.pop(var, None)
                    continue
                val = str(val).strip().replace("\n", "")
                sec[var] = val
                os.environ[var] = val
                SECRETS.add(val)
                stored[k] = "${env:" + var + "}"
            self._write_secrets(sec)
            cfg = build_llm_config(spec, stored)
            data["llm"]["models"][name] = {"provider": provider_id, "plugin": plugin_for(spec), "values": stored, "config": cfg,
                                           "created": prev.get("created") or time.strftime("%Y-%m-%dT%H:%M:%S"),
                                           "updated": time.strftime("%Y-%m-%dT%H:%M:%S")}
            self._save(data)
            return data["llm"]["models"][name]

    def delete_llm(self, name: str) -> bool:
        with self._lock:
            data = self.load()
            if name not in data["llm"]["models"]:
                return False
            del data["llm"]["models"][name]
            data["llm"]["pins"] = {t: r for t, r in data["llm"]["pins"].items() if r.split(":", 1)[0] != name}
            prefix = llm_env_var(name, "")
            self._write_secrets({k: v for k, v in self._read_secrets().items() if not k.startswith(prefix)})
            self._save(data)
            return True

    def masked_llm(self, name: str) -> dict[str, Any] | None:
        m = self.llm_models().get(name)
        if not m:
            return None
        spec = llm_provider(m["provider"])
        sk = secret_keys(spec)
        vals = {k: (MASK if k in sk else v) for k, v in m.get("values", {}).items()}
        return {"name": name, "provider": m["provider"], "values": vals, "secrets_set": sorted(k for k in m.get("values", {}) if k in sk),
                "created": m.get("created"), "updated": m.get("updated")}

    def set_llm_pins(self, pins: dict[str, str]) -> dict[str, str]:
        with self._lock:
            data = self.load()
            data["llm"]["pins"] = {str(k): str(v) for k, v in pins.items() if v}
            self._save(data)
            return dict(data["llm"]["pins"])

    # --- plugin settings ------------------------------------------------------------------------------------------------
    def plugin_config(self, plugin_id: str) -> dict[str, Any]:
        return dict(self.load()["plugin_config"].get(plugin_id) or {})

    def set_plugin_config(self, plugin_id: str, values: dict[str, Any], secret_paths: set[str] | frozenset[str] = frozenset(),
                          ) -> dict[str, Any]:
        """Save top-level config overrides for one plugin (applied at the next start). Values of ``secret_paths`` go to
        secrets.env; a blank or masked secret keeps the saved one. ``None`` removes an override (profile value again)."""
        with self._lock:
            data = self.load()
            prev = dict(data["plugin_config"].get(plugin_id) or {})
            sec = self._read_secrets()
            out = dict(prev)
            for k, v in values.items():
                if v is None:
                    out.pop(k, None)
                    sec.pop(cfg_env_var(plugin_id, k), None)
                    continue
                if k in secret_paths or (isinstance(v, str) and SECRET_NAME_RE.search(k)):
                    if v in ("", MASK):
                        continue
                    var = cfg_env_var(plugin_id, k)
                    sec[var] = str(v).strip()
                    os.environ[var] = sec[var]
                    SECRETS.add(sec[var])
                    out[k] = "${env:" + var + "}"
                    continue
                out[k] = v
            self._write_secrets(sec)
            if out:
                data["plugin_config"][plugin_id] = out
            else:
                data["plugin_config"].pop(plugin_id, None)
            self._save(data)
            return out

    # --- plugins -------------------------------------------------------------------------------------------------------
    def plugin_switches(self) -> dict[str, bool]:
        return {k: not bool(v.get("disabled")) for k, v in self.load()["plugins"].items()}

    def set_plugins(self, enabled: dict[str, bool], drop: set[str] | frozenset[str] = frozenset()) -> None:
        """Record plugin switches (applied at the next start: plugins wire services together at load time).
        Ids in ``drop`` lose their switch, handing the decision back to the profile."""
        with self._lock:
            data = self.load()
            for pid, on in enabled.items():
                if pid in drop:
                    data["plugins"].pop(pid, None)
                else:
                    data["plugins"][pid] = {"disabled": not on}
            self._save(data)
