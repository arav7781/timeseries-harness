"""Connector contract, registry and the read-only SQL guard.

A connector is configuration + a small interface: ``test``, ``list_objects``, ``describe``, ``read`` and (optionally)
``write`` / ``merge`` / ``history``. Kinds are registered by name, so a third-party plugin adds a new source with
``ctx.connectors.register_kind("sap", SapConnector)`` and every tool, playbook and the lakehouse can use it.
Connections are created lazily: a missing credential only fails when that connection is used.
"""

from __future__ import annotations

import re
import threading
from abc import ABC, abstractmethod
from typing import Any, ClassVar

import pandas as pd

from tsharness.kernel.config import substitute_env
from tsharness.kernel.effects import Disposer
from tsharness.kernel.errors import ConnectorError, HarnessError

DEFAULT_ROW_LIMIT = 1_000_000


class Connector(ABC):
    kind: ClassVar[str] = "base"
    capabilities: ClassVar[frozenset[str]] = frozenset({"read"})
    description: ClassVar[str] = ""

    def __init__(self, name: str, **config: Any):
        self.name = name
        self.config = config

    # --- required -----------------------------------------------------------------------------------------------
    @abstractmethod
    def test(self) -> dict[str, Any]: ...

    @abstractmethod
    def list_objects(self, prefix: str | None = None, limit: int = 200) -> list[dict[str, Any]]: ...

    @abstractmethod
    def describe(self, obj: str) -> dict[str, Any]: ...

    @abstractmethod
    def read(self, obj_or_query: str | None, limit: int | None = None, **opts: Any) -> pd.DataFrame: ...

    # --- optional -----------------------------------------------------------------------------------------------
    def write(self, df: pd.DataFrame, target: str, mode: str = "append", *, keys: list[str] | None = None,
              partition_by: list[str] | None = None, **opts: Any) -> dict[str, Any]:
        raise ConnectorError(f"connector '{self.name}' ({self.kind}) is read-only")

    def history(self, obj: str, limit: int = 20) -> list[dict[str, Any]]:
        raise ConnectorError(f"connector '{self.name}' ({self.kind}) has no table history")

    def close(self) -> None:
        return None

    def info(self) -> dict[str, Any]:
        safe = {k: v for k, v in self.config.items() if not re.search(r"(?i)key|secret|token|password|credential", k)}
        return {"name": self.name, "kind": self.kind, "capabilities": sorted(self.capabilities),
                "description": self.description, "config": safe}


# --------------------------------------------------------------------------------------------------------------------
# Read-only SQL guard
# --------------------------------------------------------------------------------------------------------------------

_READ_ROOTS = ("Select", "Union", "Intersect", "Except", "With", "Describe", "Show", "Subquery", "Values")
_WRITE_NODES = ("Insert", "Update", "Delete", "Merge", "Create", "Drop", "Alter", "TruncateTable", "Grant", "Copy",
                "Command", "Set", "Use", "Transaction", "Commit", "Rollback", "LoadData")


def ensure_read_only(sql: str, dialect: str | None = None, limit: int | None = DEFAULT_ROW_LIMIT) -> str:
    """Accept a single read-only statement (SELECT/WITH/UNION/SHOW/DESCRIBE); add a LIMIT if missing.
    Raises ConnectorError(code=SQL_NOT_READ_ONLY) for anything that could modify data."""
    import sqlglot
    from sqlglot import exp

    text = sql.strip().rstrip(";")
    if re.match(r"(?is)^\s*(show|describe|desc)\b", text):
        return text
    try:
        stmts = [s for s in sqlglot.parse(text, read=dialect) if s is not None]
    except Exception as e:  # noqa: BLE001
        raise ConnectorError(f"could not parse SQL: {e}", code="SQL_PARSE_ERROR") from e
    if len(stmts) != 1:
        raise ConnectorError("exactly one SQL statement is allowed", code="SQL_NOT_READ_ONLY")
    st = stmts[0]
    if type(st).__name__ not in _READ_ROOTS:
        raise ConnectorError(f"only read-only queries are allowed (got {type(st).__name__})", code="SQL_NOT_READ_ONLY")
    for node in st.walk():
        n = node[0] if isinstance(node, tuple) else node
        if type(n).__name__ in _WRITE_NODES:
            raise ConnectorError(f"query contains a write operation ({type(n).__name__})", code="SQL_NOT_READ_ONLY")
    if limit and isinstance(st, exp.Select) and st.args.get("limit") is None:
        st = st.limit(limit)
    return st.sql(dialect=dialect)


def looks_like_sql(s: str) -> bool:
    return bool(re.match(r"(?is)^\s*(select|with|show|describe|desc)\b", s or ""))


def quote_ident(name: str, q: str = '"') -> str:
    """Quote a possibly dotted identifier (catalog.schema.table)."""
    parts = [p.strip('`"[]') for p in name.split(".")]
    for p in parts:
        if not re.fullmatch(r"[A-Za-z0-9_\-$]+", p):
            raise ConnectorError(f"invalid identifier part {p!r}", code="BAD_IDENTIFIER")
    end = "]" if q == "[" else q
    return ".".join(f"{q}{p}{end}" for p in parts)


# --------------------------------------------------------------------------------------------------------------------
# Registry service (ctx.connectors)
# --------------------------------------------------------------------------------------------------------------------

class ConnectorService:
    def __init__(self) -> None:
        self._kinds: dict[str, type[Connector]] = {}
        self._configs: dict[str, dict[str, Any]] = {}
        self._live: dict[str, Connector] = {}
        self._lock = threading.RLock()

    def register_kind(self, kind: str, cls: type[Connector]) -> Disposer:
        self._kinds[kind] = cls
        return Disposer(lambda: self._kinds.pop(kind, None))

    def kinds(self) -> dict[str, str]:
        return {k: (c.description or c.__doc__ or "").strip().split("\n")[0] for k, c in sorted(self._kinds.items())}

    def configure(self, name: str, kind: str, **config: Any) -> Disposer:
        self._configs[name] = {"kind": kind, **config}
        self._live.pop(name, None)
        return Disposer(lambda: (self._configs.pop(name, None), self._drop(name)))

    def add(self, connector: Connector) -> Disposer:
        """Register an already-constructed connector instance."""
        self._live[connector.name] = connector
        self._configs.setdefault(connector.name, {"kind": connector.kind})
        return Disposer(lambda: (self._configs.pop(connector.name, None), self._drop(connector.name)))

    def remove(self, name: str) -> bool:
        """Forget a connection (closing it if open)."""
        with self._lock:
            known = name in self._configs or name in self._live
            self._configs.pop(name, None)
            self._drop(name)
            return known

    def create(self, name: str, kind: str, **config: Any) -> Connector:
        """Build a connector without registering it (used to test a draft configuration)."""
        if kind not in self._kinds:
            raise HarnessError(f"unknown connector kind '{kind}'", code="UNKNOWN_CONNECTOR_KIND")
        return self._kinds[kind](name, **substitute_env(config, strict=False))

    def is_open(self, name: str) -> bool:
        return name in self._live

    def capabilities(self, kind: str) -> list[str]:
        cls = self._kinds.get(kind)
        return sorted(cls.capabilities) if cls else []

    def config_of(self, name: str) -> dict[str, Any] | None:
        return dict(self._configs[name]) if name in self._configs else None

    def _drop(self, name: str) -> None:
        c = self._live.pop(name, None)
        if c:
            try:
                c.close()
            except Exception:  # noqa: BLE001
                pass

    def names(self) -> list[str]:
        return sorted(self._configs)

    def get(self, name: str) -> Connector:
        with self._lock:
            if name in self._live:
                return self._live[name]
            if name not in self._configs:
                raise HarnessError(f"unknown connection '{name}' (configured: {', '.join(self.names()) or 'none'})",
                                   code="UNKNOWN_CONNECTION")
            cfg = dict(self._configs[name])
            kind = cfg.pop("kind")
            if kind not in self._kinds:
                raise HarnessError(f"unknown connector kind '{kind}' (available: {', '.join(sorted(self._kinds))})",
                                   code="UNKNOWN_CONNECTOR_KIND")
            cfg = substitute_env(cfg, strict=False)
            conn = self._kinds[kind](name, **cfg)
            self._live[name] = conn
            return conn

    def list(self) -> list[dict[str, Any]]:
        out = []
        for n in self.names():
            cfg = self._configs[n]
            cls = self._kinds.get(cfg["kind"])
            out.append({"name": n, "kind": cfg["kind"], "available": cls is not None,
                        "capabilities": sorted(cls.capabilities) if cls else [], "connected": n in self._live})
        return out

    def close_all(self) -> None:
        for n in list(self._live):
            self._drop(n)
