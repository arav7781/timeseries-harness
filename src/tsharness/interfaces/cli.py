"""``tsh`` — command line for the TimeSeries Harness.

    tsh doctor                       check plugins, LLM routes, connectors
    tsh run weekly-forecast -p source=data/m5/sales.parquet -p h=12
    tsh chat "forecast next 12 weeks for CA and recommend orders"
    tsh call match_invoices -a open_cases=true
    tsh datasets m5 | synthetic | network
    tsh demo                         end-to-end demo on real M5 data (plan + B2B network)
    tsh serve                        REST API + the web agent (one conversation for everything)
    tsh mcp                          MCP server over stdio (claude mcp add tsh -- tsh mcp)
    tsh llm providers | list | add | test | pin | remove    model providers (same store as Settings → Models)
"""

from __future__ import annotations

import asyncio
import json
import sys
from pathlib import Path
from typing import Any

import typer
from rich.console import Console
from rich.panel import Panel
from rich.table import Table

from tsharness.interfaces.common import dumps, load_harness, parse_kv, plugin_table

app = typer.Typer(add_completion=False, no_args_is_help=True, help="TimeSeries Harness: agentic forecasting, planning and execution for supply chain.")
datasets = typer.Typer(help="Download / generate demo datasets.")
app.add_typer(datasets, name="datasets")
llm_app = typer.Typer(help="Model providers: add Claude, OpenAI, Azure, Gemini, Vertex, OpenRouter, Groq, Ollama… (same as Settings → Models).")
app.add_typer(llm_app, name="llm")
console = Console()

ProjectOpt = typer.Option(None, "--project", "-C", help="Project folder (with tsh.yaml). Default: current folder.")
ProfileOpt = typer.Option(None, "--profile", help="Profile name (default from tsh.yaml or 'default').")


def _h(project: Path | None, profile: str | None, mode: str | None = None) -> Any:
    return load_harness(project, profile, mode)


def _print_json(obj: Any) -> None:
    console.print_json(dumps(obj))


# ---------------------------------------------------------------------------------------------------------------------
@app.command()
def init(path: Path = typer.Argument(Path("."), help="Folder to initialise")) -> None:
    """Create tsh.yaml and .env.example in a project folder."""
    path.mkdir(parents=True, exist_ok=True)
    cfg = path / "tsh.yaml"
    if cfg.exists():
        console.print(f"[yellow]{cfg} exists — left unchanged[/]")
    else:
        cfg.write_text(EXAMPLE_YAML)
        console.print(f"[green]wrote {cfg}[/]")
    env = path / ".env.example"
    if not env.exists():
        env.write_text("# copy to .env and fill in; tsh.yaml loads it via env_files (or add models in the web UI: Models)\n"
                       "DEEPSEEK_API_KEY=\nANTHROPIC_API_KEY=\nLLM_GATEWAY_BASE_URL=\nLLM_GATEWAY_API_KEY=\nLLM_GATEWAY_MODEL=\n")
        console.print(f"[green]wrote {env}[/]")


@app.command()
def doctor(project: Path | None = ProjectOpt, profile: str | None = ProfileOpt,
           ping_llm: bool = typer.Option(False, "--ping-llm", help="Also send a tiny request to the default model")) -> None:
    """Check that plugins load, show LLM routes and test configured connectors."""
    h = _h(project, profile)
    t = Table(title=f"Plugins (profile {h.ctx.state.get('profile_name')})")
    for c in ("id", "status", "provides"):
        t.add_column(c)
    bad = 0
    for r in plugin_table(h):
        ok = r["status"] == "loaded"
        bad += int(r["status"].startswith("failed"))
        t.add_row(r["id"], f"[{'green' if ok else 'yellow' if r['status'] == 'disabled' else 'red'}]{r['status']}[/]", ", ".join(r["provides"]))
    console.print(t)
    console.print(f"tools: {len(h.ctx.tools.all())}   agents: {len(h.ctx.agents.list()) if h.ctx.has('agents') else 0}   home: {h.home}")
    if h.ctx.has("llm"):
        llm = h.ctx.llm
        for name, a in llm.routes().items():
            avail = getattr(a, "available", True)
            console.print(f"LLM route [bold]{name}[/] {'(default) ' if name == llm.default_route else ''}model={a.default_model} "
                          f"{'[green]credentials ok[/]' if avail else '[yellow]no credentials[/]'}")
        if llm.task_routes:
            console.print("model router: " + ", ".join(f"{k}→{llm.route_for(k)}" for k in llm.task_routes))
        if ping_llm:
            asyncio.run(_ping(h))
    if h.ctx.has("connectors"):
        for name in h.ctx.connectors.names():
            try:
                res = h.ctx.connectors.get(name).test()
                console.print(f"connector {name}: [green]ok[/] {res if isinstance(res, str) else ''}")
            except Exception as e:  # noqa: BLE001
                console.print(f"connector {name}: [red]{type(e).__name__}: {str(e)[:120]}[/]")
    raise typer.Exit(1 if bad else 0)


async def _ping(h: Any) -> None:
    from tsharness.llm.base import GenerateOptions, Message, assemble

    adapter, model = h.ctx.llm.resolve(None)
    try:
        msg = await assemble(adapter.stream(GenerateOptions(messages=[Message(role="user", content="Reply with the word pong.")], model=model,
                                                            max_tokens=20)))
        console.print(f"LLM ping ({model}): [green]{(msg.text or '').strip()[:40]}[/]")
    except Exception as e:  # noqa: BLE001
        console.print(f"LLM ping ({model}): [red]{e}[/]")


@app.command()
def plugins(project: Path | None = ProjectOpt, profile: str | None = ProfileOpt) -> None:
    """List plugins with what they provide."""
    h = _h(project, profile)
    t = Table()
    for c in ("id", "bundle", "status", "description"):
        t.add_column(c, overflow="fold")
    for r in plugin_table(h):
        t.add_row(r["id"], r["bundle"], r["status"], r["description"])
    console.print(t)


@app.command()
def profile(project: Path | None = ProjectOpt, profile: str | None = ProfileOpt,
            dump_config: bool = typer.Option(True, "--dump-config/--no-dump-config")) -> None:
    """Show the composed plugin tree (secrets redacted)."""
    h = _h(project, profile)
    console.print(h.dump_config())


@app.command()
def tools(project: Path | None = ProjectOpt, profile: str | None = ProfileOpt, name: str | None = typer.Argument(None)) -> None:
    """List tools (or show one tool's parameters)."""
    h = _h(project, profile)
    if name:
        _print_json(h.ctx.tools.get(name).describe())
        return
    t = Table()
    for c in ("tool", "risk", "description"):
        t.add_column(c, overflow="fold")
    for td in sorted(h.ctx.tools.all(), key=lambda x: x.name):
        t.add_row(td.name, td.risk.value, td.description.split("\n")[0][:110])
    console.print(t)


@app.command()
def call(tool_name: str, args: list[str] = typer.Option(None, "--arg", "-a", help="key=value (JSON values allowed)"),
         json_args: str | None = typer.Option(None, "--json", help="Arguments as a JSON object"),
         project: Path | None = ProjectOpt, profile: str | None = ProfileOpt,
         yes: bool = typer.Option(False, "--yes", "-y", help="Approve write/external actions without asking")) -> None:
    """Call one tool directly (through approvals, guardrails and the audit trail)."""
    h = _h(project, profile, "auto_approve" if yes else None)
    a = {**(json.loads(json_args) if json_args else {}), **parse_kv(args)}

    async def go() -> Any:
        await h.start()
        _attach_cli_approvals(h)
        res = await h.ctx.tools.invoke(tool_name, a, agent="cli")
        await h.ctx.events.drain()
        await h.stop()
        return res

    res = asyncio.run(go())
    _print_json({"error": res.is_error, **res.summary, "artifacts": res.artifacts})
    raise typer.Exit(1 if res.is_error else 0)


def _attach_cli_approvals(h: Any) -> None:
    async def ask(req: Any) -> bool:
        console.print(Panel(f"[bold]{req.tool}[/] ({req.risk}) requested by {req.agent or 'user'}\nreason: {req.reason}\n"
                            f"args: {json.dumps(req.arguments, default=str)[:600]}", title="Approval needed", border_style="yellow"))
        ans = await asyncio.to_thread(lambda: typer.confirm("Approve?", default=False))
        return bool(ans)

    if sys.stdin.isatty():
        h.ctx.approvals.set_handler(ask)


@app.command()
def run(playbook: str = typer.Argument(..., help="weekly-forecast | medallion-refresh"),
        params: list[str] = typer.Option(None, "--param", "-p", help="key=value (JSON values allowed)"),
        params_file: Path | None = typer.Option(None, "--params-file", help="YAML/JSON with parameters"),
        project: Path | None = ProjectOpt, profile: str | None = ProfileOpt,
        yes: bool = typer.Option(False, "--yes", "-y", help="Approve publishing / write steps without asking")) -> None:
    """Run a deterministic playbook (no LLM needed). Steps stream as they run."""
    import yaml

    h = _h(project, profile, "auto_approve" if yes else None)
    p = yaml.safe_load(params_file.read_text()) if params_file else {}
    p.update(parse_kv(params))

    def on_step(ev: dict[str, Any]) -> None:
        if ev["status"] == "running":
            console.print(f"[cyan]▶ {ev['n']:>2} {ev['tool']}[/]  {ev.get('why', '')}")
        elif ev["status"] == "skipped":  # optional step whose plugin is not loaded: no "running" line came before it
            console.print(f"[yellow]– {ev['n']:>2} {ev['tool']} skipped[/]  {(ev.get('summary') or {}).get('skipped', '')}")
        else:
            col = "green" if ev["status"] == "ok" else "red"
            console.print(f"[{col}]  {ev['status']}[/] in {ev.get('seconds')}s  {', '.join(ev.get('artifacts') or [])}")

    async def go() -> dict[str, Any]:
        await h.start()
        _attach_cli_approvals(h)
        h.ctx.events.on("playbook/step", on_step)
        out = await h.ctx.playbooks.run(playbook, p, agent="cli")
        await h.ctx.events.drain()
        await h.stop()
        return out

    out = asyncio.run(go())
    console.print(Panel(f"status: {out['status']}  run: {out['run_id']}  {out['seconds']}s" + (f"\n[red]{out['error']}[/]" if out["error"] else ""),
                        title=out["playbook"]))
    _print_json(out["result"])
    raise typer.Exit(0 if out["status"] == "ok" else 1)


@app.command()
def chat(message: str | None = typer.Argument(None, help="One message (omit for an interactive session)"),
         agent: str | None = typer.Option(None, "--agent", help="Agent or agent profile (default orchestrator)"),
         session_id: str | None = typer.Option(None, "--session", help="Continue a session"),
         project: Path | None = ProjectOpt, profile: str | None = ProfileOpt,
         show_tools: bool = typer.Option(True, "--tools/--no-tools", help="Show tool calls as they happen")) -> None:
    """Talk to the agents. Tool calls stream; write/external actions ask for approval."""
    h = _h(project, profile)

    async def go() -> None:
        await h.start()
        _attach_cli_approvals(h)
        s = h.ctx.sessions.open(session_id) if session_id else h.ctx.sessions.create(agent=agent or "orchestrator", title=(message or "chat")[:60])

        def on_delta(sid: str, who: str, ch: Any) -> None:
            if sid == s.id and ch.type == "text-delta":
                console.print(ch.text, end="", markup=False, highlight=False)

        def on_revision(sid: str, who: str, unverified: list[str]) -> None:
            # the rewrite streams next and replaces the answer above; printed text cannot be taken back, so mark the break
            if sid == s.id:
                console.print(f"\n\n[yellow]↻ Revised answer[/] [dim](not found in any tool output: {', '.join(unverified[:8])})[/]\n")

        def on_result(call: Any, result: Any, run: Any, secs: float) -> None:
            if show_tools and run.session_id == s.id:
                col = "red" if result.is_error else "green"
                brief = ", ".join(f"{k}={str(v)[:40]}" for k, v in list(result.summary.items())[:4])
                console.print(f"\n[{col}]⚙ {call.name}[/] ({secs:.1f}s) {brief}")

        h.ctx.events.on("agent/delta", on_delta)
        h.ctx.events.on("agent/revision", on_revision)
        h.ctx.events.on("tool/result", on_result)
        console.print(f"[dim]session {s.id} — agent {agent or s.meta.agent}. Ctrl-D to exit.[/]")
        msgs = [message] if message else None
        while True:
            if msgs is not None:
                if not msgs:
                    break
                text = msgs.pop(0)
            else:
                try:
                    text = await asyncio.to_thread(lambda: console.input("[bold cyan]you ›[/] "))
                except (EOFError, KeyboardInterrupt):
                    break
                if not text.strip():
                    continue
            res = await h.ctx.agents.run_turn(s, text, agent=agent)
            console.print()
            if res.error:
                console.print(f"[red]{res.error}[/]")
            v = res.verification or {}
            if v:
                console.print(f"[dim]steps {res.steps} · tool calls {res.tool_calls} · numbers verified {v.get('verified', 0)}/{v.get('total', 0)}"
                              f"{' · UNVERIFIED: ' + ', '.join(map(str, v.get('unverified', [])[:5])) if v.get('unverified') else ''}[/]")
        await h.ctx.events.drain()
        await h.stop()

    asyncio.run(go())


@app.command()
def serve(host: str = "127.0.0.1", port: int = 8765, project: Path | None = ProjectOpt, profile: str | None = ProfileOpt,
          home: Path | None = typer.Option(None, help="State folder (artifacts, documents, audit). Default: <project>/.tsh")) -> None:
    """Start the REST API and the web agent UI (ask anything; answers come with charts, diagrams and approvals)."""
    import uvicorn

    from tsharness.interfaces.api.app import create_app

    h = load_harness(project, profile, home=home)
    h.ctx.state["run_scheduler"] = True  # this long-running process runs the local scheduled jobs
    console.print(f"[green]TimeSeries Harness[/] → http://{host}:{port}   (API docs at /docs)")
    uvicorn.run(create_app(h), host=host, port=port, log_level="warning")


@app.command()
def demo(dataset: str = typer.Option("m5", help="m5 (real Walmart data) | synthetic"), horizon: int = 8,
         network: bool = typer.Option(True, help="Also run the B2B execution layer on top of the plan"),
         project: Path | None = ProjectOpt, profile: str | None = ProfileOpt,
         home: Path | None = typer.Option(None, help="State folder. Default: <project>/.tsh")) -> None:
    """Run the end-to-end demo headless (plan + network) and print what happened. `tsh serve` then shows it in the web UI."""
    from tsharness.demo import run_demo

    h = load_harness(project, profile, "auto_approve", home=home)

    async def go() -> None:
        await h.start()
        h.ctx.events.on("demo/step", lambda r: r["status"] != "start" and console.print(
            f"{'[green]✓' if r['status'] == 'ok' else '[red]✕'}[/] {r['step']:<11} {r['detail']}  [dim]{r['t']}s[/]"), owner="cli")
        out = await run_demo(h, dataset, horizon=horizon, network=network, agent="demo")
        await h.ctx.events.drain()
        r = out.get("plan") or {}
        if r:
            ev = r.get("ensemble_vs_baseline") or {}
            console.print(Panel.fit(
                f"data quality {r.get('dq_score_before')} → {r.get('dq_score_after')}\n"
                f"forecast MASE {ev.get('ensemble_mase')} vs seasonal-naive {ev.get('baseline_mase')} ({ev.get('improvement_pct')}% better)\n"
                f"coherence gap {round(r.get('coherence_gap_before') or 0, 1)} → {round(r.get('coherence_gap_after') or 0, 6)}\n"
                f"orders {r.get('inventory', {}).get('total_recommended_order_units')} units · exceptions {r.get('exceptions', {}).get('total')}",
                title="plan"))
        if out.get("drafts"):
            console.print(Panel.fit(f"draft POs {out['drafts']}\npromises {out.get('promises')}\ndisruption {out.get('disruption')}", title="execution"))
        console.print(f"finished in {out.get('seconds')}s — run [bold]tsh serve[/] and open http://127.0.0.1:8765")
        await h.stop()

    asyncio.run(go())


@app.command()
def mcp(project: Path | None = ProjectOpt, profile: str | None = ProfileOpt,
        allow_write: bool = typer.Option(False, "--allow-write", help="Let MCP clients call write tools (still approval-gated)")) -> None:
    """Serve the harness tools over MCP (stdio)."""
    from tsharness.interfaces.mcp_server import run_stdio

    asyncio.run(run_stdio(_h(project, profile, "auto_deny"), allow_write=allow_write))


@app.command()
def audit(project: Path | None = ProjectOpt, profile: str | None = ProfileOpt, limit: int = 20,
          actor: str | None = None) -> None:
    """Verify the audit hash chain and show recent records."""
    h = _h(project, profile)
    gov = h.ctx.governance
    v = gov.audit.verify()
    console.print(f"audit chain: {'[green]intact[/]' if v['ok'] else '[red]BROKEN at #' + str(v.get('broken_at_seq')) + ': ' + v.get('reason', '') + '[/]'}"
                  f" ({v['records']} records)")
    t = Table()
    for c in ("seq", "actor", "action", "target"):
        t.add_column(c)
    for r in gov.audit.query(actor=actor, limit=limit):
        t.add_row(str(r["seq"]), r["actor"], r["action"], str(r.get("target") or ""))
    console.print(t)
    raise typer.Exit(0 if v["ok"] else 2)


@app.command()
def sessions(project: Path | None = ProjectOpt, profile: str | None = ProfileOpt) -> None:
    """List chat sessions."""
    h = _h(project, profile)
    for m in h.ctx.sessions.list()[-30:]:
        console.print(f"{m.id}  {m.agent:<20} {m.title}")


# ---- datasets -----------------------------------------------------------------------------------------------------
@datasets.command("m5")
def ds_m5(out: Path = typer.Option(Path("data/m5"), help="Output folder")) -> None:
    """Download the M5 (Walmart) dataset and build the weekly CA/TX FOODS_3 subset with items and positions."""
    from tsharness.datasets.m5 import prepare_m5

    _print_json(prepare_m5(out))


@datasets.command("synthetic")
def ds_synth(out: Path = typer.Option(Path("data/synthetic"), help="Output folder"), weeks: int = 156, seed: int = 7) -> None:
    """Generate synthetic retail sales with known data-quality problems injected."""
    from tsharness.datasets.synthetic import generate_retail

    _print_json(generate_retail(seed=seed, n_weeks=weeks).save(out))


@datasets.command("network")
def ds_network(out: Path = typer.Option(Path("data/network"), help="Output folder"),
               sales: Path = typer.Option(..., help="Sales file whose items/locations the network should trade"),
               item_col: str = "item", location_col: str = "store", today: str | None = None, seed: int = 0) -> None:
    """Generate a trading network (partners, X12/EDIFACT documents, receipts, EPCIS) around a dataset's items."""
    from datetime import date

    import pandas as pd

    from tsharness.datasets.network import generate_network

    df = pd.read_parquet(sales) if sales.suffix == ".parquet" else pd.read_csv(sales)
    items = sorted(df[item_col].astype(str).unique())
    locs = sorted(df[location_col].astype(str).unique())
    t = date.fromisoformat(today) if today else None
    _print_json(generate_network(items, locs, today=t, seed=seed).save(out))


EXAMPLE_YAML = """\
# TimeSeries Harness project config.  `tsh profile` shows the composed plugin tree.
profile: default

# dotenv files with credentials (never committed; values are redacted from logs and tool output)
env_files: [.env]

patch:
  - id: llm.openai
    config:
      default: deepseek            # or gateway / any OpenAI-compatible provider below
  # - id: connectors
  #   config:
  #     connections:
  #       warehouse: {kind: databricks, server_hostname: ${env:DATABRICKS_HOST}, http_path: ${env:DATABRICKS_HTTP_PATH},
  #                   access_token: ${env:DATABRICKS_TOKEN}, catalog: main, schema: supply}
  # - id: lakehouse
  #   config: {connection: warehouse}
"""


# ---------------------------------------------------------------------------------------------------------------------
# tsh llm: the same model store the web UI writes (<home>/settings.yaml + secrets.env)
def _store(project: Path | None, profile: str | None) -> tuple[Any, Any]:
    from tsharness.interfaces.settings import SettingsStore

    h = _h(project, profile)
    return h, SettingsStore(h.home)


@llm_app.command("providers")
def llm_providers() -> None:
    """Every provider you can add, and what it needs."""
    from tsharness.llm.catalog import llm_catalog

    t = Table(title="Model providers")
    for c in ("id", "provider", "group", "fields", "ready"):
        t.add_column(c)
    for p in llm_catalog():
        fields = ", ".join(f["key"] + ("*" if f["required"] else "") for f in p["fields"] if not f.get("advanced"))
        t.add_row(p["id"], p["label"], p["group"], fields, "yes" if p["driver"]["installed"] else f"no: {p['driver']['install']}")
    console.print(t)


@llm_app.command("list")
def llm_list(project: Path | None = ProjectOpt, profile: str | None = ProfileOpt) -> None:
    """Configured models and which one serves each task."""
    h, store = _store(project, profile)
    svc = h.ctx.llm
    ui = store.llm_models()
    t = Table(title="Models")
    for c in ("name", "model", "endpoint", "source", "ready"):
        t.add_column(c)
    for name, a in svc.routes().items():
        info = getattr(a, "provider_info", {}) or {}
        t.add_row(name, str(a.default_model), str(info.get("base_url") or "-"), "ui/cli" if name in ui else "tsh.yaml",
                  "yes" if getattr(a, "available", True) else "no")
    console.print(t)
    r = Table(title="Routing (task -> model)")
    for c in ("task", "pinned", "uses now"):
        r.add_column(c)
    for task in svc.tasks():
        r.add_row(task, svc.pins.get(task) or (f"{svc.pins['*']} (all)" if svc.pins.get("*") else "auto"), str(svc.route_for(task) or "-"))
    console.print(r)


@llm_app.command("add")
def llm_add(name: str = typer.Argument(..., help="Route name, e.g. claude"),
            provider: str = typer.Option(..., "--provider", "-p", help="Provider id (tsh llm providers)"),
            sets: list[str] = typer.Option(None, "--set", "-s", help="field=value, e.g. -s model=claude-opus-5-5"),
            key_env: str | None = typer.Option(None, "--key-env", help="Read the API key from this environment variable"),
            default: bool = typer.Option(False, "--default", help="Use this model for every task"),
            project: Path | None = ProjectOpt, profile: str | None = ProfileOpt) -> None:
    """Add or update a model. The API key is asked for (hidden) unless --key-env names a variable; it is stored in
    .tsh/secrets.env, never in tsh.yaml."""
    import os

    from tsharness.connectors.catalog import check_values, secret_keys
    from tsharness.interfaces.settings import NAME_RE
    from tsharness.llm.catalog import llm_provider

    if not NAME_RE.match(name):
        raise typer.BadParameter("2-40 lowercase letters, digits and single underscores, starting with a letter")
    _, store = _store(project, profile)
    spec = llm_provider(provider)
    values: dict[str, Any] = {f["key"]: f["default"] for f in spec["fields"] if f.get("default") is not None}
    values.update(parse_kv(sets or []))
    values = store.resolve_llm_values(name, spec["id"], values)
    for k in secret_keys(spec):
        req = any(f["key"] == k and f["required"] and (not f.get("auth") or values.get("auth") in f["auth"]) for f in spec["fields"])
        if values.get(k):
            continue
        if key_env:
            values[k] = os.environ.get(key_env, "")
        elif req and sys.stdin.isatty():
            values[k] = typer.prompt(f"{k.replace('_', ' ')} for {spec['label']}", hide_input=True)
    errs = check_values(spec, values)
    if errs:
        raise typer.BadParameter("; ".join(errs))
    saved = store.save_llm(name, spec["id"], values)
    if default:
        model = saved["config"].get("model")
        store.set_llm_pins({**store.llm_pins(), "*": f"{name}:{model}" if model else name})
    console.print(f"[green]saved[/] {name} ({spec['label']}, model {saved['config'].get('model') or '-'})"
                  f"{' and set as the default for every task' if default else ''}. Restart `tsh serve` if it is running.")


@llm_app.command("test")
def llm_test(name: str, model: str | None = typer.Option(None, help="Model id to try (default: the route's)"),
             project: Path | None = ProjectOpt, profile: str | None = ProfileOpt) -> None:
    """Send one short prompt and list the endpoint's models."""
    from tsharness.interfaces.api.llm_routes import probe

    h = _h(project, profile)
    a = h.ctx.llm.routes().get(name)
    if a is None:
        raise typer.BadParameter(f"no model '{name}' (tsh llm list)")
    res = asyncio.run(probe(a, model))
    models = res.pop("models", [])
    _print_json({**res, "models_found": len(models), "models_sample": models[:15]})
    raise typer.Exit(0 if res.get("ok") else 1)


@llm_app.command("pin")
def llm_pin(task: str = typer.Argument(..., help="default | reasoning | extract | narrate | … or * for every task"),
            ref: str | None = typer.Argument(None, help="route or route:model; omit to go back to automatic"),
            project: Path | None = ProjectOpt, profile: str | None = ProfileOpt) -> None:
    """Choose which model serves a task class."""
    _, store = _store(project, profile)
    pins = store.llm_pins()
    if ref:
        pins[task] = ref
    else:
        pins.pop(task, None)
    store.set_llm_pins(pins)
    console.print(f"{task} -> {ref or 'automatic'}")


@llm_app.command("remove")
def llm_remove(name: str, project: Path | None = ProjectOpt, profile: str | None = ProfileOpt) -> None:
    """Remove a model added from the UI or the CLI (and its saved key)."""
    _, store = _store(project, profile)
    if not store.delete_llm(name):
        raise typer.BadParameter(f"'{name}' was not added from the UI or the CLI (models in tsh.yaml are edited there)")
    console.print(f"removed {name}")


def main() -> None:  # entry point
    app()


if __name__ == "__main__":
    main()
