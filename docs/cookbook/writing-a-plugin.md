# Write a plugin

Everything in the harness is a plugin, including the built-in tools. Your own plugin has the same powers as the
built-in ones: it can add tools, data sources, model providers, incident sinks and event listeners, and it can be
switched on or off and configured from the UI. This page builds one plugin step by step.

## The shape of a plugin

```python
from pydantic import BaseModel
from tsharness.kernel.context import Context
from tsharness.kernel.plugin import Plugin


class MyPlugin(Plugin):
    name = "my.plugin"                 # shown in `tsh plugins` and Settings → Plugins
    inject = ("tools", "artifacts")    # services that must exist before apply() runs
    optional = ()                      # services used when present, without blocking the load
    description = "What it adds, in one sentence."

    class Config(BaseModel):           # optional: validated from YAML, rendered as a form in the UI
        ...

    def apply(self, ctx: Context, config: Config) -> None:
        ...                            # register things on ctx, and ctx.track() each disposer
```

`inject` decides the load order: the loader applies your plugin once every service it names exists. Everything you
register returns a disposer. Pass it to `ctx.track()` so that switching the plugin off or reloading it undoes the
registration cleanly.

A plain function works too:

```python
from tsharness.kernel.plugin import plugin

@plugin(name="my.listener", inject=("tools",))
def apply(ctx, config):
    ctx.track(ctx.on("tool/result", lambda call, result, run, seconds: print(call.name, seconds)))
```

## Example: add a tool

This plugin adds `abc_classify`, which labels every series A, B or C by its share of total volume:

```python
# tsh_plugin_abc.py
import pandas as pd
from pydantic import BaseModel, Field

from tsharness.core.tools.definition import Risk, ToolResult, ToolRunContext, tool
from tsharness.kernel.context import Context
from tsharness.kernel.plugin import Plugin


class AbcPlugin(Plugin):
    name = "tools.abc"
    inject = ("tools", "artifacts")
    description = "ABC classification of series by volume."

    class Config(BaseModel):
        a_share: float = Field(default=0.80, gt=0, lt=1, description="Cumulative volume share for class A")
        b_share: float = Field(default=0.95, gt=0, lt=1, description="Cumulative volume share for classes A + B")

    def apply(self, ctx: Context, config: Config) -> None:
        store = ctx.artifacts

        class AbcArgs(BaseModel):
            handle: str = Field(description="Dataset handle (ds_…) from load_dataset")

        @tool(risk=Risk.COMPUTE, args=AbcArgs, concurrency_safe=True, tags={"planning"})
        def abc_classify(args: AbcArgs, run: ToolRunContext) -> ToolResult:
            """Label every series A, B or C by its share of total volume (the classic 80/15/5 split)."""
            df = store.get_frame(args.handle)
            vol = df.groupby("unique_id")["y"].sum().sort_values(ascending=False)
            share = vol.cumsum() / vol.sum()
            label = share.map(lambda s: "A" if s <= config.a_share else "B" if s <= config.b_share else "C")
            out = pd.DataFrame({"unique_id": vol.index, "volume": vol.values, "abc": label.values})
            meta = store.put_frame(out, "abc", parents=[args.handle], params=config.model_dump(),
                                   description="ABC classes", session_id=run.session_id)
            return ToolResult(summary={"abc_handle": meta.id, "series": len(out),
                                       "counts": out["abc"].value_counts().to_dict()},
                              artifacts=[meta.id])

        ctx.track(ctx.tools.register(abc_classify))
```

Follow these rules when you write a tool.

- **Name and description:** the function name is the tool name, and the docstring is the description the model sees.
  Make the first sentence say what the tool does.
- **Arguments:** use a pydantic model with a `description` on each field. It becomes the JSON schema the model fills in,
  and invalid arguments are rejected before your code runs.
- **Risk:** choose it honestly.
  - `read` reads data or metadata.
  - `compute` writes new artifacts only.
  - `write` changes anything outside the harness.
  - `external` talks to people or partners.

  The approval policy relies on this class. Add the `destructive` tag to anything that removes data.
- **Return value:** return a small summary plus artifact handles, never a whole table. Store tables with
  `store.put_frame(...)` and pass `parents=[...]`, so that lineage works.
- **Concurrency:** set `concurrency_safe=True` only if the tool can run alongside other tools.
- **Guardrails:** to let profile rules see values such as the order amount or the partners involved, pass
  `facts=lambda args, ctx: {...}`.

## Load it

For a module on the Python path, add a patch row to `tsh.yaml`:

```yaml
patch:
  - id: tools.abc
    use: tsh_plugin_abc:AbcPlugin
    config: {a_share: 0.7}
```

Then check that it works:

```bash
tsh plugins                         # tools.abc is listed
tsh tools abc_classify              # its arguments
tsh call abc_classify -a handle=ds_…
```

The agent offers the new tool to every agent whose tool list matches it. The copilot uses `tools: ["*"]`, so it sees
the tool at once. To give the tool to a specialist, add it to that agent's `tools:` list.

## Ship it as a package

Put the module in a package, and register it under the `tsharness.plugins` entry-point group:

```toml
# pyproject.toml of your package
[project]
name = "tsh-plugin-abc"
dependencies = ["tsharness"]

[project.entry-points."tsharness.plugins"]
abc = "tsh_plugin_abc:AbcPlugin"
```

After `pip install tsh-plugin-abc`, refer to the plugin by its entry-point name:

```yaml
patch:
  - id: tools.abc
    use: ep:abc
```

## Add a data source

A connector implements `test`, `list_objects`, `describe` and `read`. It can also implement `write` and `history`.
Register it as a new kind:

```python
import pandas as pd
from tsharness.connectors.base import Connector
from tsharness.kernel.plugin import Plugin


class CsvApiConnector(Connector):
    """A read-only source: an HTTP endpoint that returns CSV."""

    kind = "csv_api"
    capabilities = frozenset({"read"})
    description = "CSV over HTTP"

    def test(self) -> dict:
        return {"ok": True, "url": self.config["url"]}

    def list_objects(self, prefix=None, limit=200) -> list[dict]:
        return [{"name": n} for n in self.config.get("objects", [])][:limit]

    def describe(self, obj: str) -> dict:
        df = self.read(obj, limit=100)
        return {"object": obj, "columns": {c: str(t) for c, t in df.dtypes.items()}}

    def read(self, obj_or_query, limit=None, **opts) -> pd.DataFrame:
        df = pd.read_csv(f"{self.config['url'].rstrip('/')}/{obj_or_query}")
        return df.head(limit) if limit else df


class CsvApiPlugin(Plugin):
    name = "connectors.csv_api"
    inject = ("connectors",)

    def apply(self, ctx, config) -> None:
        ctx.track(ctx.connectors.register_kind("csv_api", CsvApiConnector))
```

Then any connection can use the new kind, and every tool, playbook and the lakehouse can read from it:

```yaml
patch:
  - id: connectors.csv_api
    use: tsh_plugin_abc:CsvApiPlugin
  - id: connectors
    config:
      connections:
        erp: {kind: csv_api, url: "https://erp.example.internal/exports", objects: [sales.csv, items.csv]}
```

If the source accepts SQL, pass queries through `tsharness.connectors.base.ensure_read_only(sql)` before running them.
That keeps the source read-only, like the built-in SQL connectors.

## Add a model provider

Any endpoint that speaks the OpenAI chat-completions protocol already works through the **Custom** tile. To give a
provider its own tile, with its own form and defaults, register a catalog entry from your plugin's `apply`:

```python
from tsharness.connectors.catalog import F
from tsharness.llm.catalog import register_llm_provider

register_llm_provider({
    "id": "acme_llm", "protocol": "openai", "label": "Acme LLM", "group": "Self-hosted",
    "summary": "Acme's internal model gateway.",
    "fields": [
        F("base_url", "Base URL", required=True, default="https://llm.acme.internal/v1"),
        F("api_key", "API key", secret=True, required=True),
        F("model", "Model", required=True, default="acme-large"),
    ],
})
```

`protocol` is `openai` for the OpenAI-compatible adapter, or `anthropic` for the native Claude adapter.

## Add an incident sink

A sink receives the incidents opened by failed job runs. It needs:

- `id`, `label` and `min_severity`;
- `configured()`;
- `async open(incident, report_md, report_html)`, which returns `{"ref", "url"}`;
- `async update(incident, delivery, note)`;
- `async test()`.

Register it from a plugin that injects `incidents`:

```python
class JiraSinkPlugin(Plugin):
    name = "incidents.jira"
    inject = ("incidents",)

    def apply(self, ctx, config) -> None:
        ctx.track(ctx.incidents.register_sink(JiraSink(...)))
```

## Add an agent or a skill

These need no Python.

- **Agent:** write a Markdown file with frontmatter (`name`, `description`, `tools`, `max_steps`, optional `model`),
  put it in a folder, and list the folder under `definitions_dirs` in the `core.agents` config.
- **Skill:** write a Markdown playbook with `name` and `description` frontmatter, put it in a folder, and list the
  folder under `dirs` in the `core.skills` config. The agent loads it with `load_skill`.

See [Architecture](../architecture.md#agents).

## Test it

Use the `minimal` profile to load only the core runtime and your plugin. Drive the agent with the scripted model, so
tests need no network or key. `tests/conftest.py` and `tests/unit/test_agent_loop.py` show both patterns.
