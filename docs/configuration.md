# Configuration

Every setting lives in plain YAML, and the web UI writes the same YAML. A harness is built from three layers:

1. **Profile:** a list of bundles.
2. **Bundles:** lists of plugin rows.
3. **Patches:** your changes, from `tsh.yaml` and from the UI.

`tsh profile` prints the composed result with secrets redacted, and `tsh doctor` checks that it loads and connects.

## `tsh.yaml`

`tsh init` writes this file in the project folder (the file may also be named `tsh.yml`):

```yaml
profile: default                 # which profile to load
env_files: [.env]                # dotenv files to load first (never commit them)
# home: .tsh                     # where state is kept (default: <project>/.tsh)

patch:
  - id: llm.openai               # the id of a plugin row
    config:
      default: deepseek          # deep-merged into that row's config
  - id: connectors
    config:
      connections:
        warehouse: {kind: databricks, server_hostname: "${env:DATABRICKS_HOST}",
                    http_path: "${env:DATABRICKS_HTTP_PATH}", access_token: "${env:DATABRICKS_TOKEN}", catalog: main}
  - id: lakehouse
    config: {connection: warehouse}
```

## Profiles and bundles

| Profile | Bundles | Use |
|---|---|---|
| `default` | `base, connectors, data, quality, forecasting, supply_chain, network` | Everything |
| `headless` | The same bundles | Pipelines, CI and playbooks |
| `minimal` | `base` | The kernel and core runtime only, for plugin development and tests |

To choose a profile, set `profile:` in `tsh.yaml`, set the `TSH_PROFILE` environment variable, or pass `--profile` to
any command.

The built-in bundles are in `src/tsharness/bundles/`:

| Bundle | Plugins |
|---|---|
| `base` | Sessions, artifacts, tools and approvals, skills, model adapters, agents |
| `connectors` | Data connections and the medallion lakehouse |
| `data`, `quality` | Loading and profiling data and the data-engineering helpers; data-quality checks and fixes |
| `forecasting` | The model registry, backtests, forecasts and reconciliation |
| `supply_chain` | Inventory, exceptions, scenarios, reports, playbooks, the scheduler and incidents |
| `network` | The trading network, governance, automation rules, the knowledge base and the model router |

A bundle is a list of rows:

```yaml
plugins:
  - id: tools.inventory                                  # stable id that patches refer to
    use: tsharness.tools.inventory_tools:InventoryToolsPlugin
    config:
      defaults: {service_level: 0.95, service_type: cycle}
  - id: incidents.webhook
    use: tsharness.tools.incident_tools:WebhookIncidentsPlugin
    disabled: true                                       # loaded only when switched on
```

To add your own profile or bundle, put a YAML file in `profiles/`, `.tsh/profiles/` or `bundles/` inside the project.
Files there are found before the built-in ones.

## Patches

A patch row changes a plugin row with the same `id`:

- **Config:** `config` is deep-merged: dictionaries merge, and everything else replaces.
- **Switching:** `disabled: true` or `false` switches the plugin off or on. The plugins that depend on it follow.
- **Adding a plugin:** a row with an `id` that no bundle has adds a new plugin, and must give `use:`.

```yaml
patch:
  - id: core.tools
    config: {policy: {tool_overrides: {write_back: deny}}}    # never write back from this project
  - id: incidents.azure_devops
    disabled: false
    config: {organization: contoso, project: Planning, auth: entra}
  - id: my.sap                                              # a new plugin from your own package
    use: tsh_plugin_sap:SapConnectorPlugin
    config: {host: sap.example.internal}
```

`use` takes `module:attribute`, or `ep:<name>` for a plugin registered as a Python entry point (see
[Write a plugin](cookbook/writing-a-plugin.md)).

## Environment variables and secrets

Any string can reference the environment:

| Syntax | Value |
|---|---|
| `${env:NAME}` | The variable's value. It is an error if it is unset. |
| `${env:NAME:-default}` | The value, or `default` if it is unset |

Values taken from variables whose names look secret (containing `KEY`, `SECRET`, `TOKEN`, `PASSWORD` or `CREDENTIAL`)
are recorded and redacted from tool output, logs, `tsh profile` and the audit trail.

## What the UI writes

Changes in **Settings** are saved to two files in the home folder. They are applied after `tsh.yaml`:

| File | Contents |
|---|---|
| `.tsh/settings.yaml` | Ordinary patch rows: connections, models, routing, plugin switches and plugin settings |
| `.tsh/secrets.env` | Secret values, referenced from `settings.yaml` as `${env:…}`. Mode 600, ignored by git. The API never returns them. |

The UI validates plugin settings against each plugin's `Config` model before saving them. Data connections and models
take effect at once. Other plugin settings take effect after **Restart now**. The `tsh llm` commands write to the same
files.

## The home folder

By default, state is kept in `.tsh/` inside the project. Set `home:` in `tsh.yaml`, or pass `--home` to `tsh serve`, to
move it.

| Folder | Contents |
|---|---|
| `sessions/` | Conversations |
| `artifacts/` | Datasets, forecasts, policies and reports |
| `governance/` | The audit trail, agent profiles and trust metrics |
| `scheduler/` | Jobs, runs and incidents |
| `archive/` | Earlier demo networks |

All of it is ignored by git.
