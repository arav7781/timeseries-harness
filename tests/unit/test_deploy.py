"""Settings → Deploy: the form, the values it writes, the pre-install checks and the install job, against a fake
kubectl / helm (no cluster needed)."""

from __future__ import annotations

import json
import time
from pathlib import Path

import pytest
import yaml

from tsharness.deploy.kube import (
    CHART_DIR,
    Cmd,
    DeployForm,
    Installer,
    Kube,
    helm_args,
    helm_command,
    values_for,
    values_yaml,
)

KUBECONFIG = {"current-context": "prod-eu", "contexts": [{"name": "prod-eu", "context": {"cluster": "eu-1", "user": "me"}},
                                                          {"name": "dev", "context": {"cluster": "dev-1", "namespace": "sandbox"}}],
              "users": [{"name": "me", "user": {"token": "SECRET-TOKEN"}}]}


class FakeCluster:
    """Answers the kubectl / helm calls the installer makes; records every command."""

    def __init__(self) -> None:
        self.calls: list[list[str]] = []
        self.namespaces = {"default"}
        self.secrets = {("supply-chain", "tsh-keys"): 3}
        self.can = True
        self.installed = False
        self.polls = 0
        self.pod_status = ["ContainerCreating", "Running", "Running"]

    def __call__(self, args: list[str], timeout: float = 30) -> Cmd:
        self.calls.append(args)
        a = [x for x in args if x not in ("--context", "prod-eu", "--kube-context")]
        if a[:3] == ["kubectl", "config", "view"]:
            return Cmd(0, json.dumps(KUBECONFIG), "")
        if a[:2] == ["kubectl", "version"] and "--client" in a:
            return Cmd(0, json.dumps({"clientVersion": {"gitVersion": "v1.36.2"}}), "")
        if a[:2] == ["helm", "version"]:
            return Cmd(0, "v4.3.1+gc0d08d0\n", "")
        if a[:2] == ["kubectl", "version"]:
            return Cmd(0, json.dumps({"serverVersion": {"gitVersion": "v1.35.0"}}), "")
        if a[:3] == ["kubectl", "get", "nodes"]:
            node = {"status": {"conditions": [{"type": "Ready", "status": "True"}], "capacity": {"cpu": "4", "memory": "6091852Ki"},
                               "nodeInfo": {"architecture": "arm64"}}}
            return Cmd(0, json.dumps({"items": [node]}), "")
        if a[:3] == ["kubectl", "get", "namespace"]:
            return Cmd(0, "{}", "") if a[3] in self.namespaces else Cmd(1, "", f'Error from server (NotFound): namespaces "{a[3]}" not found')
        if a[:3] == ["kubectl", "auth", "can-i"]:
            return Cmd(0 if self.can else 1, "yes\n" if self.can else "no\n", "")
        if a[:3] == ["kubectl", "get", "storageclass"]:
            sc = {"metadata": {"name": "local-path", "annotations": {"storageclass.kubernetes.io/is-default-class": "true"}},
                  "provisioner": "rancher.io/local-path"}
            return Cmd(0, json.dumps({"items": [sc]}), "")
        if a[:3] == ["kubectl", "get", "secret"]:
            n = self.secrets.get((a[a.index("-n") + 1], a[3]))
            return Cmd(0, str(n), "") if n is not None else Cmd(1, "", "Error from server (NotFound): secrets not found")
        if a[:2] == ["helm", "status"]:
            return Cmd(1, "", "Error: release: not found") if not self.installed else Cmd(0, json.dumps(
                {"version": 2, "info": {"status": "deployed"}, "chart": {"metadata": {"name": "timeseries-harness"}}}), "")
        if a[:3] == ["helm", "upgrade", "--install"]:
            self.installed = True
            return Cmd(0, "Release \"tsh\" does not exist. Installing it now.\nNAME: tsh\nREVISION: 1\nSTATUS: deployed\n", "")
        if a[:3] == ["kubectl", "get", "pods"]:
            st = self.pod_status[min(self.polls, len(self.pod_status) - 1)]
            self.polls += 1
            state = {"running": {}} if st == "Running" else {"waiting": {"reason": st}}
            pod = {"metadata": {"name": "tsh-timeseries-harness-7c9-abc"}, "spec": {"nodeName": "node-1", "containers": [{"image": "x"}]},
                   "status": {"phase": "Running" if st == "Running" else "Pending",
                              "containerStatuses": [{"ready": st == "Running" and self.polls > 2, "restartCount": 0, "state": state, "image": "x"}]}}
            return Cmd(0, json.dumps({"items": [pod]}), "")
        if a[:3] == ["kubectl", "get", "events"]:
            return Cmd(0, json.dumps({"items": [{"reason": "Started", "message": "Started container harness", "metadata": {}}]}), "")
        if a[:3] == ["kubectl", "get", "--raw"]:
            return Cmd(0, json.dumps({"ok": True, "profile": "default"}), "")
        if a[:2] == ["helm", "list"]:
            return Cmd(0, json.dumps([{"name": "tsh", "namespace": "supply-chain", "revision": "1", "status": "deployed",
                                       "chart": "timeseries-harness-0.1.0", "app_version": "0.1.0"},
                                      {"name": "other", "namespace": "x", "chart": "nginx-1.0.0"}]), "")
        if a[:2] == ["helm", "uninstall"]:
            return Cmd(0, "release \"tsh\" uninstalled\n", "")
        return Cmd(1, "", f"unexpected: {' '.join(args)}")


@pytest.fixture
def fake() -> FakeCluster:
    return FakeCluster()


@pytest.fixture
def kube(fake: FakeCluster) -> Kube:
    return Kube(runner=fake, which=lambda n: f"/usr/bin/{n}")


def test_form_validates_names() -> None:
    f = DeployForm(context="prod-eu", namespace="supply-chain", release="tsh", image="registry.example.com/tsh/harness:0.1.0")
    assert f.image_parts() == ("registry.example.com/tsh/harness", "0.1.0")
    assert DeployForm(context="c", image="localhost:5000/harness").image_parts() == ("localhost:5000/harness", "")
    assert f.fullname == "tsh-timeseries-harness"
    for bad in ({"namespace": "Supply_Chain"}, {"release": "x; rm -rf /"}, {"image": "img --set foo=bar"}, {"host": "a b"},
                {"existing_secret": "../etc"}, {"storage_gi": 0}):
        with pytest.raises(ValueError):
            DeployForm(context="c", **bad)


def test_values_match_the_chart(tmp_path: Path) -> None:
    f = DeployForm(context="prod-eu", size="large", storage_gi=50, existing_secret="tsh-keys", expose="ingress", host="tsh.corp.internal")
    v = values_for(f)
    chart_values = yaml.safe_load((CHART_DIR / "values.yaml").read_text())
    for key in v:  # every key the form writes exists in the chart
        assert key in chart_values, key
    assert v["resources"]["limits"]["memory"] == "12Gi" and v["persistence"]["size"] == "50Gi"
    assert v["ingress"] == {"enabled": True, "host": "tsh.corp.internal", "className": ""}
    assert yaml.safe_load(values_yaml(f)) == v
    args = helm_args(f, tmp_path / "v.yaml")
    assert args[:4] == ["helm", "upgrade", "--install", "tsh"] and "--kube-context" in args and "--create-namespace" in args
    assert helm_command(f).startswith("helm upgrade --install tsh ./timeseries-harness --namespace supply-chain")


def test_contexts_never_return_credentials(kube: Kube) -> None:
    c = kube.contexts()
    assert c["current"] == "prod-eu" and [x["name"] for x in c["contexts"]] == ["prod-eu", "dev"]
    assert "SECRET-TOKEN" not in json.dumps(c) and "user" not in json.dumps(c["contexts"])


def test_checks_pass_on_a_ready_cluster(kube: Kube) -> None:
    f = DeployForm(context="prod-eu", existing_secret="tsh-keys")
    res = {n: kube.check(n, f) for n in ("tools", "cluster", "nodes", "access", "namespace", "storage", "secret", "release")}
    assert all(r["status"] == "ok" for r in res.values()), res
    assert "v1.35.0" in res["cluster"]["detail"] and "arm64" in res["nodes"]["detail"]
    assert "will be created" in res["namespace"]["detail"] and "and the namespace" in res["access"]["detail"]
    assert "local-path" in res["storage"]["detail"] and "3 keys" in res["secret"]["detail"]
    assert "New install" in res["release"]["detail"]


def test_checks_explain_what_is_wrong(kube: Kube, fake: FakeCluster) -> None:
    fake.can = False
    assert kube.check("access", DeployForm(context="prod-eu"))["status"] == "fail"
    assert kube.check("secret", DeployForm(context="prod-eu", existing_secret="missing"))["status"] == "fail"
    assert kube.check("storage", DeployForm(context="prod-eu", storage_class="gold"))["status"] == "fail"
    assert kube.check("cluster", DeployForm(context="nope"))["status"] == "fail"
    # the secret is only counted: its data is never requested
    kube.check("secret", DeployForm(context="prod-eu", existing_secret="tsh-keys"))
    sec = [c for c in fake.calls if c[3:5] == ["get", "secret"]]
    assert sec and all(c[-1] == "go-template={{len .data}}" for c in sec)


def test_install_runs_helm_then_waits_for_a_healthy_pod(kube: Kube, fake: FakeCluster, tmp_path: Path) -> None:
    audit: list[tuple[str, str, dict]] = []
    inst = Installer(kube, tmp_path, audit=lambda a, t, d: audit.append((a, t, d)), poll=0.01, timeout=5)
    f = DeployForm(context="prod-eu", existing_secret="tsh-keys")
    jid = inst.start(f)
    assert inst.start(f) == jid  # the same release is not installed twice at once
    for _ in range(500):
        j = inst.get(jid)
        if j and j["done"]:
            break
        time.sleep(0.01)
    j = inst.get(jid)
    assert j and j["ok"], j
    assert [s["status"] for s in j["steps"]] == ["ok", "ok", "ok", "ok"]
    assert "revision 1" in j["steps"][1]["detail"] and "ready 1/1" in j["steps"][2]["detail"]
    assert "port-forward svc/tsh-timeseries-harness" in j["access"]["port_forward"]
    assert (tmp_path / "prod-eu--supply-chain--tsh-values.yaml").exists()
    helm = next(c for c in fake.calls if c[:3] == ["helm", "upgrade", "--install"])
    assert helm[4] == str(CHART_DIR)
    assert audit and audit[0][0] == "deploy.install" and audit[0][2]["ok"] is True


def test_install_reports_a_crashing_pod(kube: Kube, fake: FakeCluster, tmp_path: Path) -> None:
    fake.pod_status = ["ContainerCreating", "CrashLoopBackOff"]
    inst = Installer(kube, tmp_path, poll=0.01, timeout=5)
    jid = inst.start(DeployForm(context="prod-eu"))
    for _ in range(500):
        if (inst.get(jid) or {}).get("done"):
            break
        time.sleep(0.01)
    j = inst.get(jid)
    assert j and j["ok"] is False and "CrashLoopBackOff" in j["error"]
    assert j["steps"][2]["status"] == "fail" and j["steps"][3]["status"] == "wait"


def test_releases_list_only_this_chart(kube: Kube) -> None:
    rel = kube.releases("prod-eu")
    assert [r["release"] for r in rel] == ["tsh"] and rel[0]["ready"] in (0, 1)
