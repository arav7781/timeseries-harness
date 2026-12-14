"""Reversible effects: every registration returns a Disposer ("every registration should have a disposer")."""

from __future__ import annotations

import logging
from collections.abc import Callable

log = logging.getLogger("tsharness.effects")


class Disposer:
    """Idempotent undo handle. Calling it (or ``.dispose()``) runs the teardown exactly once."""

    __slots__ = ("_fn", "_done", "label")

    def __init__(self, fn: Callable[[], object] | None = None, *, label: str = "") -> None:
        self._fn = fn
        self._done = False
        self.label = label

    def __call__(self) -> None:
        self.dispose()

    def dispose(self) -> None:
        if self._done:
            return
        self._done = True
        if self._fn is not None:
            try:
                self._fn()
            except Exception:  # noqa: BLE001
                log.exception("disposer %s failed", self.label)

    @property
    def disposed(self) -> bool:
        return self._done

    def __repr__(self) -> str:  # pragma: no cover
        return f"Disposer({self.label!r}, disposed={self._done})"


class EffectScope:
    """A stack of disposers unwound in reverse order."""

    def __init__(self, name: str = "") -> None:
        self.name = name
        self._stack: list[Disposer] = []

    def add(self, d: Disposer) -> Disposer:
        self._stack.append(d)
        return d

    def dispose(self) -> None:
        while self._stack:
            self._stack.pop().dispose()

    def __len__(self) -> int:
        return len(self._stack)
