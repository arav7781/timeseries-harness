"""Typed-by-name event bus with Cordis-style dispatch modes.

Modes
-----
``emit``       call every listener in priority order, ignore results; listener errors are logged, not raised.
``serial``     like emit but awaits each listener and propagates errors.
``parallel``   run all listeners concurrently (asyncio.gather) and return their results.
``bail``       call listeners in order; the first non-``None`` result wins and is returned.
``waterfall``  middleware chain: ``listener(payload, next)``. A listener delegates with ``await next(payload)``
               (optionally rewritten) or short-circuits by returning without calling ``next``.

Every ``on`` returns a :class:`Disposer`, so registrations are reversible effects.
"""

from __future__ import annotations

import asyncio
import inspect
import itertools
import logging
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from typing import Any

from tsharness.kernel.effects import Disposer

log = logging.getLogger("tsharness.events")

Listener = Callable[..., Any]


async def _maybe_await(value: Any) -> Any:
    if inspect.isawaitable(value):
        return await value
    return value


@dataclass(order=True)
class _Entry:
    sort_key: tuple[int, int]
    fn: Listener = field(compare=False)
    owner: str = field(default="", compare=False)


class EventBus:
    def __init__(self) -> None:
        self._listeners: dict[str, list[_Entry]] = {}
        self._counter = itertools.count()
        self.loop: asyncio.AbstractEventLoop | None = None
        self.pending: set[asyncio.Task[Any]] = set()
        self.pending_threadsafe: set[Any] = set()

    # -- registration -------------------------------------------------------------------------------
    def on(self, event: str, fn: Listener, *, priority: int = 0, owner: str = "") -> Disposer:
        """Register ``fn`` for ``event``. Higher ``priority`` runs first. Returns a disposer."""
        entry = _Entry((-priority, next(self._counter)), fn, owner)
        bucket = self._listeners.setdefault(event, [])
        bucket.append(entry)
        bucket.sort()

        def _off() -> None:
            lst = self._listeners.get(event, [])
            if entry in lst:
                lst.remove(entry)

        return Disposer(_off, label=f"on:{event}")

    def listeners(self, event: str) -> list[Listener]:
        return [e.fn for e in self._listeners.get(event, [])]

    def has(self, event: str) -> bool:
        return bool(self._listeners.get(event))

    # -- dispatch -----------------------------------------------------------------------------------
    def _bind(self) -> None:
        try:
            self.loop = asyncio.get_running_loop()
        except RuntimeError:
            pass

    async def emit(self, event: str, *args: Any, **kwargs: Any) -> None:
        self._bind()
        for fn in list(self.listeners(event)):
            try:
                await _maybe_await(fn(*args, **kwargs))
            except Exception:  # noqa: BLE001 - emit never breaks the caller
                log.exception("listener for %s failed", event)

    def emit_nowait(self, event: str, *args: Any, **kwargs: Any) -> None:
        """Fire-and-forget from sync code. Sync listeners run inline; async ones are scheduled."""
        for fn in list(self.listeners(event)):
            try:
                res = fn(*args, **kwargs)
                if inspect.isawaitable(res):
                    try:
                        loop = asyncio.get_running_loop()
                        task = loop.create_task(res)  # type: ignore[arg-type]
                        self.pending.add(task)
                        task.add_done_callback(self.pending.discard)
                    except RuntimeError:
                        # called from a worker thread (sync tools run in threads): hand over to the harness loop
                        main = getattr(self, "loop", None)
                        if main is not None and main.is_running() and inspect.iscoroutine(res):
                            fut = asyncio.run_coroutine_threadsafe(res, main)
                            self.pending_threadsafe.add(fut)
                            fut.add_done_callback(self.pending_threadsafe.discard)
                        elif inspect.iscoroutine(res):
                            res.close()  # no loop at all: avoid "never awaited" warnings
            except Exception:  # noqa: BLE001
                log.exception("listener for %s failed", event)

    async def drain(self, timeout: float = 120.0) -> None:
        """Wait for fire-and-forget listener tasks (e.g. rule actions) — used by tests, CLI runs and shutdown."""
        import concurrent.futures

        deadline = asyncio.get_running_loop().time() + timeout
        while self.pending or self.pending_threadsafe:
            if asyncio.get_running_loop().time() > deadline:
                break
            tasks = list(self.pending) + [asyncio.wrap_future(f) for f in list(self.pending_threadsafe)
                                          if isinstance(f, concurrent.futures.Future)]
            await asyncio.wait(tasks, timeout=max(0.01, deadline - asyncio.get_running_loop().time()))

    async def serial(self, event: str, *args: Any, **kwargs: Any) -> None:
        self._bind()
        for fn in list(self.listeners(event)):
            await _maybe_await(fn(*args, **kwargs))

    async def parallel(self, event: str, *args: Any, **kwargs: Any) -> list[Any]:
        fns = list(self.listeners(event))
        return list(await asyncio.gather(*(_maybe_await(fn(*args, **kwargs)) for fn in fns)))

    async def bail(self, event: str, *args: Any, **kwargs: Any) -> Any:
        for fn in list(self.listeners(event)):
            res = await _maybe_await(fn(*args, **kwargs))
            if res is not None:
                return res
        return None

    async def waterfall(self, event: str, payload: Any, *extra: Any) -> Any:
        fns = list(self.listeners(event))

        async def run(i: int, value: Any) -> Any:
            if i >= len(fns):
                return value

            async def nxt(v: Any = value) -> Any:
                return await run(i + 1, v)

            return await _maybe_await(fns[i](value, nxt, *extra))

        return await run(0, payload)


Awaitable_ = Awaitable  # re-export convenience for type hints in plugins
