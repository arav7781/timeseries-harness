"""Configuration helpers: YAML loading, deep merge, ``${env:VAR}`` substitution and secret tracking.

``${env:NAME}``            value of the environment variable (error if unset)
``${env:NAME:-default}``   value or default
Values substituted from variables whose name looks secret (KEY, SECRET, TOKEN, PASSWORD, CREDENTIAL) are
recorded in :data:`SECRETS` so that the harness can redact them from tool output and logs.
"""

from __future__ import annotations

import copy
import os
import re
from pathlib import Path
from typing import Any

import yaml

from tsharness.kernel.errors import ConfigError

_ENV_RE = re.compile(r"\$\{env:([A-Za-z_][A-Za-z0-9_]*)(?::-(.*?))?\}")
_SECRET_NAME = re.compile(r"(KEY|SECRET|TOKEN|PASSWORD|PASSWD|CREDENTIAL|PRIVATE)", re.I)


class SecretRegistry:
    def __init__(self) -> None:
        self._values: set[str] = set()

    def add(self, value: str) -> None:
        if value and len(value) >= 6:
            self._values.add(value)

    def redact(self, text: str) -> str:
        for v in sorted(self._values, key=len, reverse=True):
            if v in text:
                text = text.replace(v, "***REDACTED***")
        return text

    def redact_obj(self, obj: Any) -> Any:
        if not self._values:
            return obj
        if isinstance(obj, str):
            return self.redact(obj)
        if isinstance(obj, dict):
            return {k: self.redact_obj(v) for k, v in obj.items()}
        if isinstance(obj, list):
            return [self.redact_obj(v) for v in obj]
        return obj

    def __len__(self) -> int:
        return len(self._values)


SECRETS = SecretRegistry()


def substitute_env(obj: Any, *, strict: bool = True) -> Any:
    """Recursively replace ``${env:...}`` references."""
    if isinstance(obj, str):

        def repl(m: re.Match[str]) -> str:
            name, default = m.group(1), m.group(2)
            val = os.environ.get(name)
            if val is None:
                if default is not None:
                    val = default
                elif strict:
                    raise ConfigError(f"environment variable {name} is not set (referenced as ${{env:{name}}})")
                else:
                    val = ""
            if _SECRET_NAME.search(name):
                SECRETS.add(val)
            return val

        return _ENV_RE.sub(repl, obj)
    if isinstance(obj, dict):
        return {k: substitute_env(v, strict=strict) for k, v in obj.items()}
    if isinstance(obj, list):
        return [substitute_env(v, strict=strict) for v in obj]
    return obj


def deep_merge(base: Any, override: Any) -> Any:
    """Merge ``override`` into a copy of ``base``. Dicts merge recursively; everything else replaces."""
    if isinstance(base, dict) and isinstance(override, dict):
        out = copy.deepcopy(base)
        for k, v in override.items():
            out[k] = deep_merge(out[k], v) if k in out else copy.deepcopy(v)
        return out
    return copy.deepcopy(override)


def load_yaml(path: str | Path) -> Any:
    p = Path(path)
    if not p.exists():
        raise ConfigError(f"config file not found: {p}")
    try:
        return yaml.safe_load(p.read_text()) or {}
    except yaml.YAMLError as e:  # pragma: no cover
        raise ConfigError(f"invalid YAML in {p}: {e}") from e
