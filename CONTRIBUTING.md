# Contributing

Thank you for helping. Bug reports, fixes, new connectors, new tools and better docs are all welcome.

## Set up

```bash
git clone https://github.com/arav7781/timeseries-harness.git && cd timeseries-harness
uv sync --all-extras            # includes the dev tools (pytest, ruff, mypy)
uv run pytest -q                # unit and integration tests; no network or API key needed
```

The tests drive the agent with a scripted model, so they run offline.

## Before you open a pull request

```bash
uv run ruff check path/to/changed_file.py ...    # lint what you changed, including import order
uv run pytest -q                                  # all tests pass
```

The existing code still has a few style warnings from `ruff check src tests`. A pull request should not add new ones.

- **Tests:** add or update tests for what you change. Unit tests go in `tests/unit/` and end-to-end tests in
  `tests/integration/`.
- **Scope:** keep each pull request to one change, with a short description of what it does and why.
- **Docs:** if you change behaviour that users see, update the README or the page in `docs/` that describes it.
- **Secrets:** never commit credentials, `.env` files, certificates or anything from `.tsh/`. `.gitignore` covers the
  usual places, but check `git status` before you commit.

## Where things go

| You want to add | Start here |
|---|---|
| A tool | A plugin that registers it; see [Write a plugin](docs/cookbook/writing-a-plugin.md). Choose the risk class carefully: it decides what needs approval. |
| A data source | A `Connector` subclass registered with `ctx.connectors.register_kind`, plus a catalog entry in `src/tsharness/connectors/catalog.py` for its UI form |
| A model provider | A catalog entry in `src/tsharness/llm/catalog.py`. Anything OpenAI-compatible needs no new code. |
| A forecasting model | `src/tsharness/forecasting/models.py`, with the demand classes it serves |
| A data-quality check | `src/tsharness/quality/` |
| An agent or a skill | A Markdown file in `src/tsharness/agents/definitions/` or `src/tsharness/skills/` |

Plugins that serve a narrow need, such as one ERP system, are often better as a separate package that registers a
`tsharness.plugins` entry point. That way they can ship on their own schedule.

## Principles

These keep the harness trustworthy. Please keep to them.

- **Code computes and the model explains.** A number shown to a user must come from a tool result.
- **Tools never change their inputs.** They write new artifacts with lineage.
- **Approval is decided by risk class.** Anything that writes outside the harness or contacts a partner is `write` or
  `external`, so it asks for approval.
- **Secrets stay out of model context, logs and the audit trail.**

## Reporting a security problem

Please do not open a public issue for a security problem. Contact the maintainer privately through their GitHub
profile instead.

## License

By contributing, you agree that your contributions are licensed under the [MIT License](LICENSE).
