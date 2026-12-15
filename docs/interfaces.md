# Interfaces

The harness can be used in four ways. All of them use the same tools, approvals and audit trail.

| Interface | Start it with | Best for |
|---|---|---|
| Web UI | `tsh serve` | Planners: the chat, settings, approvals, live jobs |
| CLI | `tsh …` | Scripts, CI and quick checks |
| REST API with live events | `tsh serve` | Other applications and dashboards |
| MCP server | `tsh mcp` | AI clients such as Claude Code or Claude Desktop |

## The web UI

`tsh serve` starts the web UI and the REST API on http://127.0.0.1:8765. Use `--host 0.0.0.0` to listen on all
interfaces, and `--port` to change the port.

The UI is a single conversation with one agent. Each answer shows its work:

- **Steps:** each tool the agent runs, live, with its arguments and result under *details*.
- **Visuals:** forecast fan charts, model leaderboards, reconciliation before and after, what-if comparisons, disruption
  plans, supplier scorecards, invoice holds, and any chart or diagram the agent draws. Each visual has a caption.
- **Approval cards:** for write and external actions. You approve or reject them in place.
- **A verification badge:** shows how many numbers in the answer were traced to tool output.

Conversations are stored on the server, and they replay with their visuals. Attach CSV, Parquet or Excel files with the
paperclip, or drag them in. **Settings** holds the tabs for data connections, models, schedules, plugins and deploy.

## The CLI

Every command takes `-C/--project <folder>` (the default is the current folder) and `--profile <name>`.

| Command | What it does |
|---|---|
| `tsh init [folder]` | Writes `tsh.yaml` and `.env.example` |
| `tsh doctor` | Checks plugins, model routes and connections |
| `tsh plugins` | Lists the loaded plugins, with what each provides |
| `tsh profile` | Prints the composed configuration, with secrets redacted |
| `tsh tools [name]` | Lists the tools, or shows one tool's arguments |
| `tsh call <tool> -a key=value …` | Calls one tool. Use `--json '{…}'` for complex arguments and `--yes` to approve a write. |
| `tsh run <playbook> -p key=value …` | Runs `weekly-forecast` or `medallion-refresh`. Use `--params-file` for YAML or JSON parameters and `--yes` to approve writes. |
| `tsh chat ["message"]` | Asks one question, or starts an interactive chat. `--agent` picks an agent or profile, and `--session` continues a conversation. |
| `tsh serve` | Starts the web UI and REST API |
| `tsh mcp` | Starts the MCP server on stdio |
| `tsh demo` | Runs the demo. `--dataset m5` or `--dataset synthetic`; `--no-network` skips the trading network. |
| `tsh audit` | Verifies the audit chain and shows recent records. `--actor` filters them. |
| `tsh sessions` | Lists conversations |
| `tsh datasets m5`, `synthetic`, `network` | Builds the demo datasets in `data/` |
| `tsh llm providers`, `list`, `add`, `test`, `pin`, `remove` | Manages models; see [Models](models.md) |

Argument values are parsed as JSON when possible, so `-a h=12`, `-a 'ids=["CA_1"]'` and `-a flag=true` work.

## The REST API

`tsh serve` also serves the REST API. Its interactive OpenAPI documentation is at http://127.0.0.1:8765/docs. The main
endpoints are:

| Area | Endpoints |
|---|---|
| Conversations | `GET /api/sessions`, `GET /api/sessions/{sid}`, `POST /api/sessions/{sid}/messages` |
| Live events | `GET /api/events`: a server-sent event stream of steps, tool calls, approvals, job progress and incidents |
| Tools and playbooks | `GET /api/tools`, `POST /api/tools/{name}`, `GET /api/playbooks`, `POST /api/playbooks/{name}/run`, `GET /api/runs` |
| Approvals | `GET /api/approvals`, `POST /api/approvals/{rid}` |
| Artifacts | `GET /api/artifacts`, `GET /api/artifacts/{handle}`, `…/data`, `…/download` |
| Jobs | `GET /api/jobs`, `POST /api/jobs/plan`, `POST /api/jobs/{id}/run`, `POST /api/jobs/{id}/enabled`, `GET /api/jobs/{id}/runs`, `DELETE /api/jobs/{id}` |
| Incidents | `GET /api/incidents`, `GET /api/incidents/{iid}`, `…/report.md`, `POST /api/incidents/{iid}/status`, `GET /api/incidents/sinks` |
| Exceptions and cases | `GET /api/exceptions`, `POST /api/exceptions/{eid}`, `GET /api/cases` |
| Views | `GET /api/view/plan`, `…/inventory`, `…/reconcile`, `…/network`, `…/series/{uid}` |
| Settings | `/api/settings/connections…`, `/api/settings/llm…`, `/api/settings/plugins…`, `POST /api/settings/restart` |
| Deploy | `GET /api/deploy`, `POST /api/deploy/check/{name}`, `POST /api/deploy/install`, `GET /api/deploy/releases`, `POST /api/deploy/uninstall` |
| Other | `GET /api/audit`, `POST /api/upload`, `GET /api/health` |

Write calls through REST go through the same approval policy. A request for approval appears in `/api/approvals` and
in the live event stream, and waits there for a decision.

The API has no built-in authentication. Keep it on `127.0.0.1`, or put it behind an authenticating proxy; see
[Deploy](deploy.md#security-defaults).

## The MCP server

`tsh mcp` exposes the tools to any MCP client over stdio, and exposes artifacts as resources at
`tsh://artifact/<handle>`.

```bash
claude mcp add tsh -- tsh mcp -C /path/to/project
```

- **Tool annotations:** each tool is marked read-only, destructive or open-world from its risk class, so the client can
  show the right prompts.
- **Writes:** `write` and `external` tools are hidden unless you add `--allow-write`. With that flag, the client counts
  as the person approving its own calls. Guardrail escalations are still refused, because an MCP client cannot sign an
  approval in the audit trail.
- **Audit:** calls are recorded in the audit trail with the actor `mcp`.
