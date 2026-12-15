# Schedules and incidents

The harness can run the planning loop on its own: a weekly forecast every Monday, an exception scan every morning, or a
lakehouse refresh every night. Jobs run inside the harness or as Databricks Jobs. When a run fails, an incident is
opened and can be filed where your team works.

## Jobs

A job has three parts: what runs, when it runs, and where it runs.

| What runs | Example |
|---|---|
| A playbook | `weekly_forecast` or `medallion_refresh`, with parameters. No model needed. |
| A tool | `scan_exceptions`, `match_invoices`, `monitor_forecasts`, with arguments |
| A request to the agent | *"Summarise this week's exceptions and draft POs"*, answered by the copilot or another agent |
| Job code | Python, PySpark or SQL, for example from `generate_spark_job`. It is checked by `check_job_code` before it is saved. |

**When:** a 5-field cron expression (`0 6 * * MON` means Mondays at 06:00), a shortcut such as `@daily` or `@weekly`, or
an interval such as `15m`, `6h` or `1d`. Every schedule is read in its own IANA timezone, for example `Asia/Kolkata`.

**Where:** `local` runs the job in this harness, and `databricks` deploys it as a Databricks Job.

You can create jobs in three ways:

- **In the UI:** **Settings → Schedules**. The form shows the next run times in plain words before you save.
- **By asking the agent:** for example *"Run the weekly forecast every Monday at 6 am India time."* The agent calls
  `plan_job` to show what will happen, then `schedule_job`.
- **From the REST API:** `/api/jobs`.

Saving, pausing, deleting and running a job now are `write` actions, so each asks for approval.

## Watching a run

While a job runs, its card in **Schedules** shows the number of tool calls, the failures and the last tool called.
Every tool call is recorded, including calls inside an agent turn or a playbook. If a write step is waiting for approval
(publishing gold tables, for example), the card says so and shows **Approve** and **Reject** buttons.

`list_jobs` and `job_runs` give the same information to the agent. The run history is kept in `.tsh/scheduler/`.

Only one harness process runs the local jobs for a project. A second process on the same project sees that the jobs
are already running elsewhere and does not run them twice.

## Running on Databricks

With `target: databricks`, saving the job deploys it to your workspace. The harness takes four steps:

1. **Package:** it builds its own wheel and uploads it to a Unity Catalog volume, for example
   `/Volumes/main/planning/tsh`. You can give an existing `.whl` path or pip spec instead.
2. **Entry script:** it uploads a small entry script to `/Workspace/Shared/tsharness/`. The script loads the harness with
   only the connections the job uses.
3. **Job:** it creates or updates a Databricks Job with a schedule in the job's timezone, tagged `tsharness`.
4. **After deploy:** the runs continue when the harness is off. `job_runs` shows them with links to Databricks.

| Option | Meaning |
|---|---|
| `connection` | A Databricks connection; its workspace and credentials deploy and run the job |
| `compute` | `serverless` (the default), `existing_cluster` with a `cluster_id`, or `new_cluster` with a runtime, node type and worker count |
| `wheel` | A volume folder to upload the package to, or a `.whl` path or pip spec |
| `secret_scope` | The Databricks secret scope that holds the connection secrets the job needs |
| `home` | A volume folder where runs keep their artifacts; empty means a temporary folder for each run |
| `approve_writes` | Off by default: unattended runs refuse write and external steps unless you turn this on |
| `timeout_minutes`, `notify` | The run timeout (120 minutes by default) and an email address for failures |

Secret values never go into the job definition. Each connection secret becomes an environment variable named
`TSH_SECRET_<CONNECTION>__<FIELD>`, which the entry script reads from the secret scope. Before deploying, `plan_job`
lists the exact keys to create in the scope.

## Incidents

An incident is opened when a run fails. By default it is also opened when a tool call inside the run failed but the
run recovered (`open_on: any_tool_error`). Set `open_on: run_failed` to open incidents only for failed runs. Each
incident holds a report with:

- the failing tool calls and their errors;
- a hint about the likely cause;
- the run and its tool timeline.

A failed run is `high` severity, and a recovered failure is `medium`. When the same failure happens again, it adds an
occurrence to the open incident instead of opening a new one. With `auto_resolve` on (the default), the job's next
clean run resolves the incident.

You can acknowledge, resolve, reopen or download incidents as Markdown in **Schedules**, or through `/api/incidents`.
The agent reads them with `list_incidents` and `get_incident`.

## Incident sinks

Sinks send incidents where your team works. Both sinks are off by default. To turn one on, go to **Settings → Plugins**
and fill in its settings. **Test** checks the connection without creating anything.

### Azure DevOps (`incidents.azure_devops`)

Files each incident as a work item, and comments on the work item each time the failure repeats.

| Setting | Meaning |
|---|---|
| `organization`, `project` | Where the work items go, for example `https://dev.azure.com/contoso` and `Planning` |
| `work_item_type` | `Bug` by default, or `Issue`, `Task` or your process's own type |
| `area_path`, `iteration_path`, `assigned_to`, `tags` | Optional fields for the work item |
| `auth` | `entra`: your Azure sign-in (`az login`), a managed identity or a service principal. `pat`: a personal access token with *Work Items: Read & write*. |
| `min_severity` | File only incidents at or above this severity (`medium` by default) |
| `comment_on_repeat` | Comment on each repeat (on by default) |

### Webhook (`incidents.webhook`)

Posts each incident to a Slack or Microsoft Teams incoming webhook, or to any JSON endpoint, such as PagerDuty,
Opsgenie or your own service.

| Setting | Meaning |
|---|---|
| `webhook_url` | The URL. It is a secret, so it is saved to `.tsh/secrets.env`. |
| `style` | `slack` or `teams` for a text message; `json` for the full incident and report |
| `min_severity`, `comment_on_repeat` | As above |

A plugin can add its own sink, for example for ServiceNow or Jira. See [Write a plugin](cookbook/writing-a-plugin.md).
