"""Context: a repository of services plus a scope of reversible effects.

Plugins never import each other's concrete classes; they find services by stable key (``ctx.tools``,
``ctx.llm``, ``ctx.artifacts`` ...). Each plugin is applied inside its own child scope (``ctx.fork``) so that
unloading the plugin unwinds everything it registered: services, event listeners and custom effects.
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

from tsharness.kernel.effects import Disposer, EffectScope
from tsharness.kernel.errors import DuplicateService, ServiceNotFound
from tsharness.kernel.events import EventBus, Listener

_MISSING = object()


class _Registry:
    """Shared between a root context and all its forks."""

    def __init__(self) -> None:
        self.services: dict[str, Any] = {}
        self.owners: dict[str, str] = {}
        self.events = EventBus()
        self.state: dict[str, Any] = {}  # free-form shared state (home dir, project config, ...)


class Context:
    def __init__(self, *, _registry: _Registry | None = None, scope: str = "root") -> None:
        object.__setattr__(self, "_reg", _registry or _Registry())
        object.__setattr__(self, "_scope", EffectScope(scope))
        object.__setattr__(self, "scope_name", scope)
        object.__setattr__(self, "_children", [])

    # -- services -----------------------------------------------------------------------------------
    def provide(self, key: str, service: Any, *, replace: bool = False) -> Disposer:
        reg: _Registry = self._reg
        if key in reg.services and not replace:
            raise DuplicateService(
                f"service '{key}' already provided by '{reg.owners.get(key)}'", code="DUPLICATE_SERVICE"
            )
        previous = reg.services.get(key, _MISSING)
        prev_owner = reg.owners.get(key)
        reg.services[key] = service
        reg.owners[key] = self.scope_name

        def _undo() -> None:
            if reg.services.get(key) is service:
                if previous is _MISSING:
                    reg.services.pop(key, None)
                    reg.owners.pop(key, None)
                else:
                    reg.services[key] = previous
                    reg.owners[key] = prev_owner or ""
            reg.events.emit_nowait("service/removed", key)

        d = self._scope.add(Disposer(_undo, label=f"provide:{key}"))
        reg.events.emit_nowait("service/provided", key)
        return d

    def get(self, key: str, default: Any = _MISSING) -> Any:
        try:
            return self._reg.services[key]
        except KeyError:
            if default is _MISSING:
                raise ServiceNotFound(
                    f"service '{key}' is not available; is the plugin that provides it loaded?"
                ) from None
            return default

    def has(self, key: str) -> bool:
        return key in self._reg.services

    def services(self) -> dict[str, str]:
        """Map of service key -> owning plugin scope."""
        return dict(self._reg.owners)

    def __getattr__(self, key: str) -> Any:
        if key.startswith("__"):
            raise AttributeError(key)
        return self.get(key)

    def __setattr__(self, key: str, value: Any) -> None:  # pragma: no cover - guard against misuse
        raise AttributeError("use ctx.provide(key, service) to register services")

    # -- events -------------------------------------------------------------------------------------
    @property
    def events(self) -> EventBus:
        return self._reg.events

    @property
    def state(self) -> dict[str, Any]:
        return self._reg.state

    def on(self, event: str, fn: Listener, *, priority: int = 0) -> Disposer:
        d = self._reg.events.on(event, fn, priority=priority, owner=self.scope_name)
        return self._scope.add(d)

    # -- effects ------------------------------------------------------------------------------------
    def effect(self, setup: Callable[[], Callable[[], object] | None]) -> Disposer:
        """Run ``setup`` now; if it returns a callable, that callable runs when the scope is disposed."""
        teardown = setup()
        return self._scope.add(Disposer(teardown if callable(teardown) else None, label="effect"))

    def track(self, d: Disposer) -> Disposer:
        return self._scope.add(d)

    def fork(self, scope: str) -> Context:
        child = Context(_registry=self._reg, scope=scope)
        self._children.append(child)
        return child

    def dispose(self) -> None:
        for child in reversed(self._children):
            child.dispose()
        self._children.clear()
        self._scope.dispose()

    def __repr__(self) -> str:  # pragma: no cover
        return f"Context(scope={self.scope_name!r}, services={sorted(self._reg.services)})"
