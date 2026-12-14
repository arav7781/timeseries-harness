"""Plugin protocol.

A plugin is either

* a class with ``name``, optional ``inject`` (required service keys), optional ``Config`` (pydantic model) and
  ``apply(ctx, config)``; or
* a plain function decorated with :func:`plugin`.

``inject`` decides load order: the loader applies a plugin only once every service it injects exists.
``optional`` lists services that are used when present but do not block loading.
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any, ClassVar

from pydantic import BaseModel

from tsharness.kernel.context import Context


class Plugin:
    name: ClassVar[str] = ""
    inject: ClassVar[tuple[str, ...]] = ()
    optional: ClassVar[tuple[str, ...]] = ()
    provides: ClassVar[tuple[str, ...]] = ()  # documentation + `tsh plugins list`
    Config: ClassVar[type[BaseModel] | None] = None
    description: ClassVar[str] = ""

    def apply(self, ctx: Context, config: Any) -> None:  # pragma: no cover - interface
        raise NotImplementedError


class _FunctionPlugin(Plugin):
    def __init__(self, fn: Callable[[Context, Any], None]) -> None:
        self._fn = fn

    def apply(self, ctx: Context, config: Any) -> None:
        self._fn(ctx, config)


def plugin(
    *,
    name: str,
    inject: tuple[str, ...] = (),
    optional: tuple[str, ...] = (),
    provides: tuple[str, ...] = (),
    config: type[BaseModel] | None = None,
    description: str = "",
) -> Callable[[Callable[[Context, Any], None]], type[Plugin]]:
    """Turn ``def apply(ctx, config)`` into a Plugin class."""

    def deco(fn: Callable[[Context, Any], None]) -> type[Plugin]:
        attrs = {
            "name": name,
            "inject": inject,
            "optional": optional,
            "provides": provides,
            "Config": config,
            "description": description or (fn.__doc__ or "").strip(),
            "__init__": lambda self: _FunctionPlugin.__init__(self, fn),
            "__module__": fn.__module__,
        }
        return type(fn.__name__, (_FunctionPlugin,), attrs)

    return deco


def as_plugin(obj: Any) -> Plugin:
    """Normalise a class, instance or decorated function into a Plugin instance."""
    if isinstance(obj, Plugin):
        return obj
    if isinstance(obj, type) and issubclass(obj, Plugin):
        return obj()
    if callable(obj) and hasattr(obj, "apply"):
        return obj  # duck-typed
    raise TypeError(f"{obj!r} is not a plugin (expected a Plugin subclass or @plugin function)")
