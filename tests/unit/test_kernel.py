import pytest
from pydantic import BaseModel

from tsharness.kernel import Context, Plugin, ServiceNotFound
from tsharness.kernel.config import SECRETS, deep_merge, substitute_env
from tsharness.kernel.errors import PluginLoadError
from tsharness.kernel.loader import Loader, Row, compose_rows

# --- plugins used by the loader tests (referenced as "tests.unit.test_kernel:...") -------------------------


class ProvideA(Plugin):
    name = "a"

    class Config(BaseModel):
        value: int = 1

    def apply(self, ctx, config):
        ctx.provide("a", {"value": config.value})


class NeedsA(Plugin):
    name = "b"
    inject = ("a",)

    def apply(self, ctx, config):
        ctx.provide("b", ctx.a["value"] * 10)


class NeedsMissing(Plugin):
    name = "c"
    inject = ("nope",)

    def apply(self, ctx, config):  # pragma: no cover
        pass


def test_services_and_disposal():
    ctx = Context()
    child = ctx.fork("p1")
    child.provide("svc", 42)
    seen = []
    child.on("ping", lambda x: seen.append(x))
    assert ctx.svc == 42
    ctx.events.emit_nowait("ping", 1)
    assert seen == [1]
    child.dispose()
    with pytest.raises(ServiceNotFound):
        _ = ctx.svc
    ctx.events.emit_nowait("ping", 2)
    assert seen == [1]  # listener removed with the scope


async def test_event_modes():
    ctx = Context()
    ctx.on("w", lambda v, nxt: nxt(v + 1))
    ctx.on("w", lambda v, nxt: nxt(v * 2))
    assert await ctx.events.waterfall("w", 3) == 8
    ctx.on("b", lambda: None)
    ctx.on("b", lambda: "first")
    ctx.on("b", lambda: "second")
    assert await ctx.events.bail("b") == "first"

    async def short(v, nxt):
        return "stop"

    ctx2 = Context()
    ctx2.on("w", short, priority=10)
    ctx2.on("w", lambda v, nxt: nxt("never"))
    assert await ctx2.events.waterfall("w", 1) == "stop"


def test_loader_orders_by_inject_regardless_of_row_order():
    ctx = Context()
    loader = Loader(ctx)
    rows = [
        Row(id="b", use="tests.unit.test_kernel:NeedsA"),
        Row(id="a", use="tests.unit.test_kernel:ProvideA", config={"value": 7}),
    ]
    loader.load_rows(rows)
    assert ctx.b == 70
    loader.unload("a")
    assert not ctx.has("a")


def test_loader_reports_unsatisfied_inject():
    ctx = Context()
    with pytest.raises(PluginLoadError, match="nope"):
        Loader(ctx).load_rows([Row(id="c", use="tests.unit.test_kernel:NeedsMissing")])
    loader = Loader(ctx)
    loader.load_rows([Row(id="c", use="tests.unit.test_kernel:NeedsMissing")], strict=False)
    assert "c" in loader.failed


def test_compose_rows_patches(tmp_path):
    (tmp_path / "b1.yaml").write_text(
        "plugins:\n  - id: x\n    use: m:X\n    config: {a: 1, nested: {k: 1}}\n  - id: y\n    use: m:Y\n"
    )
    prof = {"bundles": ["b1"], "patch": [{"id": "x", "config": {"nested": {"j": 2}}}]}
    rows, _ = compose_rows(prof, patches=[{"id": "y", "disabled": True}, {"id": "z", "use": "m:Z"}], search=[tmp_path])
    by = {r.id: r for r in rows}
    assert by["x"].config == {"a": 1, "nested": {"k": 1, "j": 2}}
    assert by["y"].disabled
    assert by["z"].use == "m:Z"


def test_env_substitution_and_secret_redaction(monkeypatch):
    monkeypatch.setenv("TSH_TEST_API_KEY", "supersecretvalue")
    out = substitute_env({"k": "${env:TSH_TEST_API_KEY}", "d": "${env:TSH_UNSET_VAR:-fallback}"})
    assert out == {"k": "supersecretvalue", "d": "fallback"}
    assert "supersecretvalue" not in SECRETS.redact("token=supersecretvalue")
    assert deep_merge({"a": {"b": 1}}, {"a": {"c": 2}}) == {"a": {"b": 1, "c": 2}}
