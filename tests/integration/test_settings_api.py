"""Settings API: add an ADLS connection from the UI (secrets kept out of config and responses), browse, preview,
validate, use it from the agent's tools, survive a restart, remove it; plugin switches with dependency cascade."""

from __future__ import annotations

import os
import stat

import numpy as np
import pandas as pd
import pytest
import yaml
from fastapi.testclient import TestClient

from tsharness.connectors.adls import ADLSConnector
from tsharness.interfaces.api.app import create_app
from tsharness.interfaces.settings import MASK as MASKED_VALUE
from tsharness.llm.base import LlmFailure
from tsharness.llm.scripted import ScriptedAdapter

SECRET = "c2VjcmV0LWFjY291bnQta2V5LWZvci10ZXN0cw=="


@pytest.fixture
def account(tmp_path):
    root = tmp_path / "account"
    seed = ADLSConnector("seed", account_name="acct", container="raw", local_root=str(root))
    rng = np.random.default_rng(1)
    df = pd.DataFrame([{"store": s, "sku": k, "week_ending": d, "units": float(rng.poisson(30)), "price": 1.5}
                       for s in ("S1", "S2") for k in ("A", "B") for d in pd.date_range("2023-01-06", periods=70, freq="W-FRI")])
    seed.write(df.assign(week_ending=df["week_ending"].dt.strftime("%Y-%m-%d")), "sales/weekly.csv")
    seed.write(df, "lake/sales", mode="overwrite")
    return root


def _values(root):
    return {"account_name": "acct", "container": "raw", "auth": "account_key", "account_key": SECRET, "local_root": str(root)}


def test_connection_lifecycle(make_harness, account, tmp_path):
    h = make_harness(profile="default")
    home = h.home
    with TestClient(create_app(h)) as c:
        prov = c.get("/api/settings/providers").json()
        adls = next(p for p in prov["providers"] if p["id"] == "adls")
        assert adls["driver"]["installed"] and "Cloud storage" in prov["groups"]

        r = c.post("/api/settings/connections/test", json={"provider": "adls", "values": {"account_name": "acct", "container": "raw", "auth": "account_key"}})
        assert r.status_code == 422 and "Account key" in r.json()["detail"]
        draft = c.post("/api/settings/connections/test", json={"provider": "adls", "values": _values(account)}).json()
        assert draft["ok"] and {o["path"] for o in draft["objects"]} == {"sales", "lake"}

        assert c.post("/api/settings/connections", json={"name": "Bad Name", "provider": "adls", "values": _values(account)}).status_code == 422
        saved = c.post("/api/settings/connections", json={"name": "azure_lake", "provider": "adls", "values": _values(account), "create": True})
        assert saved.status_code == 200, saved.text
        conn = saved.json()["connection"]
        assert conn["source"] == "ui" and conn["secrets_set"] == ["account_key"] and SECRET not in saved.text
        assert c.post("/api/settings/connections", json={"name": "azure_lake", "provider": "adls", "values": _values(account), "create": True}).status_code == 409
        assert c.post("/api/settings/connections", json={"name": "lakehouse", "provider": "delta", "values": {"root": "x"}}).status_code == 409

        # secrets: only in secrets.env (mode 600); settings.yaml holds a reference; nothing returns the value
        settings_text = (home / "settings.yaml").read_text()
        assert SECRET not in settings_text and "${env:TSH_SECRET_AZURE_LAKE__ACCOUNT_KEY}" in settings_text
        assert SECRET in (home / "secrets.env").read_text()
        assert stat.S_IMODE(os.stat(home / "secrets.env").st_mode) == 0o600
        listing = c.get("/api/settings/connections").json()["connections"]
        assert SECRET not in str(listing) and {x["name"] for x in listing} >= {"azure_lake", "lakehouse"}

        assert c.post("/api/settings/connections/azure_lake/test").json()["ok"]
        objs = c.get("/api/settings/connections/azure_lake/browse", params={"prefix": "lake"}).json()["objects"]
        assert [(o["path"], o["format"]) for o in objs] == [("lake/sales", "delta")]
        pv = c.post("/api/settings/connections/azure_lake/preview", json={"object": "sales/weekly.csv"}).json()
        assert pv["ok"] and pv["mapping"]["time_col"] == "week_ending" and pv["mapping"]["target_col"] == "units"
        assert {col["name"] for col in pv["columns"]} == {"store", "sku", "week_ending", "units", "price"} and len(pv["sample"]) == 25
        va = c.post("/api/settings/connections/azure_lake/validate", json={"object": "lake/sales", "mapping": pv["mapping"]}).json()
        assert va["status"] == "ready" and va["stats"]["series"] == 4 and va["stats"]["freq"] == "W-FRI"
        bad = c.post("/api/settings/connections/azure_lake/preview", json={"object": "nope.csv"}).json()
        assert bad["ok"] is False and bad["hint"]

        # the agent's tools see it immediately (no restart)
        res = c.post("/api/tools/load_dataset", json={"source": "connector:azure_lake", "object": "lake/sales", "id_cols": ["store", "sku"],
                                                      "time_col": "week_ending", "target_col": "units"}).json()
        assert not res["is_error"] and res["summary"]["series"] == 4

        # editing with the secret left blank keeps it
        vals = {**_values(account), "account_key": "", "path": ""}
        assert c.post("/api/settings/connections", json={"name": "azure_lake", "provider": "adls", "values": vals}).status_code == 200
        assert SECRET in (home / "secrets.env").read_text()

    # restart: the connection comes back from <home>/settings.yaml + secrets.env
    os.environ.pop("TSH_SECRET_AZURE_LAKE__ACCOUNT_KEY", None)
    h2 = make_harness(profile="default")
    assert "azure_lake" in h2.ctx.connectors.names()
    assert h2.ctx.connectors.get("azure_lake").delta_storage_options() == {}  # local emulation
    assert h2.ctx.connectors.get("azure_lake")._secrets["account_key"] == SECRET
    with TestClient(create_app(h2)) as c:
        assert c.delete("/api/settings/connections/azure_lake").json() == {"deleted": "azure_lake"}
        assert "azure_lake" not in h2.ctx.connectors.names()
        assert SECRET not in (home / "secrets.env").read_text()
        assert c.delete("/api/settings/connections/lakehouse").status_code == 409


def test_plugin_switches_cascade_and_restart(make_harness):
    h = make_harness(profile="default")
    with TestClient(create_app(h)) as c:
        pl = c.get("/api/settings/plugins").json()
        byid = {p["id"]: p for p in pl["plugins"]}
        assert byid["core.tools"]["locked"] and byid["connectors"]["locked"] and not pl["restart_required"]
        assert "load_dataset" in byid["tools.data"]["tools"]
        assert c.post("/api/settings/plugins", json={"enabled": {"core.tools": False}}).status_code == 409
        dry = c.post("/api/settings/plugins", json={"enabled": {"forecasting.models": False}, "dry_run": True}).json()
        assert "tools.forecast" in dry["also_disabled"]
        r = c.post("/api/settings/plugins", json={"enabled": {"forecasting.models": False}}).json()
        assert r["restart_required"] and {"forecasting.models", "tools.forecast"} <= {p["id"] for p in r["plugins"] if not p["enabled"]}
        # switching back hands control to the profile again: no leftover override
        c.post("/api/settings/plugins", json={"enabled": {"forecasting.models": True, "tools.forecast": True}})
        assert yaml.safe_load((h.home / "settings.yaml").read_text())["plugins"] == {}
        c.post("/api/settings/plugins", json={"enabled": {"knowledge": False}})
    h2 = make_harness(profile="default")
    assert "knowledge" not in h2.loader.loaded and not h2.ctx.has("knowledge")


def test_models_and_plugin_settings_api(make_harness, monkeypatch):
    """Settings → Models: catalog, add a model live (key kept out of config and responses), pin it, test it, remove it;
    Settings → Plugins: a form from the plugin's Config, validated before it is saved; the restart guard."""
    h = make_harness(profile="default")
    key = "sk-test-model-key-0001"
    with TestClient(create_app(h)) as c:
        cat = c.get("/api/settings/llm/providers").json()
        assert {"Model labs", "Cloud platforms", "Routers & fast inference", "Self-hosted"} <= set(cat["groups"])
        assert any(p["id"] == "anthropic" and p["protocol"] == "anthropic" for p in cat["providers"])

        r = c.post("/api/settings/llm", json={"name": "router", "provider": "openrouter", "values": {"api_key": key, "model": "openrouter/auto"},
                                              "create": True, "make_default": True})
        assert r.status_code == 200, r.text
        assert key not in r.text and r.json()["model"]["values"]["api_key"] == MASKED_VALUE
        assert h.ctx.llm.route_for("reasoning") == "router:openrouter/auto"  # live, no restart
        assert c.post("/api/settings/llm", json={"name": "router", "provider": "openrouter", "values": {"api_key": "x", "model": "m"},
                                                 "create": True}).status_code == 409
        assert c.post("/api/settings/llm", json={"name": "Bad Name", "provider": "openai", "values": {}}).status_code == 422
        assert c.post("/api/settings/llm", json={"name": "oa", "provider": "openai", "values": {"model": "gpt-5"}}).status_code == 422  # no key

        listing = c.get("/api/settings/llm").json()
        assert key not in str(listing)
        m = next(x for x in listing["models"] if x["name"] == "router")
        assert m["source"] == "ui" and m["host"] == "openrouter.ai" and m["available"]
        assert listing["default"] == "router:openrouter/auto"

        # the test probe reports failures with a hint instead of raising (the adapter is replaced by one that fails)
        class Down(ScriptedAdapter):
            async def stream(self, options):
                raise LlmFailure("connection refused", code="CONNECTION")
                yield  # pragma: no cover

        h.ctx.llm.replace("router", Down())
        t = c.post("/api/settings/llm/router/test", json={}).json()
        assert t["ok"] is False and t["code"] == "CONNECTION" and "endpoint" in t["hint"]
        ok = c.post("/api/settings/llm/scripted/test", json={}).json()
        assert ok["ok"] is True and ok["latency_ms"] >= 0

        r = c.post("/api/settings/llm/pins", json={"pins": {"extract": "scripted", "*": None}}).json()
        assert r["ui_pins"] == {"extract": "scripted"} and h.ctx.llm.route_for("extract") == "scripted"
        assert c.post("/api/settings/llm/pins", json={"pins": {"extract": "nope"}}).status_code == 404
        assert c.delete("/api/settings/llm/scripted").status_code == 409  # defined by the profile
        assert c.delete("/api/settings/llm/router").status_code == 200 and "router" not in h.ctx.llm.routes()
        assert key not in (h.home / "settings.yaml").read_text() and key not in (h.home / "secrets.env").read_text()

        # plugin settings
        pc = c.get("/api/settings/plugins/core.tools/config").json()
        assert "policy" in pc["schema"]["properties"] and pc["values"]["policy"]["mode"] in ("auto_deny", "interactive", "auto_approve")
        bad = c.post("/api/settings/plugins/core.tools/config", json={"values": {"policy": {"mode": "sometimes"}}})
        assert bad.status_code == 422 and "mode" in bad.json()["detail"]
        assert c.post("/api/settings/plugins/core.tools/config", json={"values": {"nope": 1}}).status_code == 422
        good = c.post("/api/settings/plugins/core.tools/config", json={"values": {"policy": {"mode": "interactive"}}}).json()
        row = next(p for p in good["plugins"] if p["id"] == "core.tools")
        assert row["config_pending"] and good["restart_required"]
        assert next(p for p in good["plugins"] if p["id"] == "llm.openai")["managed_in"] == "models"
        assert c.post("/api/settings/restart", json={}).status_code == 400  # needs the X-TSH-Action header
