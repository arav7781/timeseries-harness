"""The web UI's live-event reducer (agent.js ``attachLive``), run in Node outside a browser.

A live run streamed the verifier's rewrite straight after the original answer, so one message read
"...or adjust service level)?## ✅ CA Store CA_3 — Complete 12-Week Re-Plan ...". ``agent/revision`` now marks where
the rewrite starts, and the reducer drops the answer streamed so far.
"""

from __future__ import annotations

import json
import shutil
import subprocess
from pathlib import Path

import pytest

AGENT_JS = Path(__file__).resolve().parents[2] / "src" / "tsharness" / "interfaces" / "web" / "agent.js"
NODE = shutil.which("node")

# loads agent.js in a VM context, stubs drawing and network calls, feeds events to the handler attachLive() registers
# and prints the current turn's parts after each event
HARNESS = r"""
"use strict";
const fs = require("fs");
const vm = require("vm");
const [src, events] = [fs.readFileSync(process.argv[2], "utf8"), JSON.parse(fs.readFileSync(process.argv[3], "utf8"))];
let handler = null;
const noop = () => {};
const sandbox = {
  console, location: { hash: "" }, window: {},
  document: { addEventListener: noop, documentElement: {}, createElement: () => ({ getContext: () => null }) },
  getComputedStyle: () => ({ fontFamily: "" }),
  onEvent: (fn) => { handler = fn; },
  badge: (k, t) => `[${k}:${t}]`, esc: (s) => String(s),
};
vm.createContext(sandbox);
vm.runInContext(src, sandbox, { filename: "agent.js" });
for (const f of ["renderBlock", "renderThread", "renderRail", "railMark", "railSettle", "railReset", "setBusy", "loadSessions",
  "refreshStatus", "refreshApprovalCount"]) sandbox[f] = noop;
sandbox.renderToolResult = () => "<chart>";
vm.runInContext(`UI.session = "ses_1"; UI.busy = true; newBlock("re-plan"); attachLive();`, sandbox);
const out = [];
for (const e of events) {
  handler(e);
  out.push(vm.runInContext(`current().parts.map((p) => p.kind === "text" ? "text:" + p.text : p.kind)`, sandbox));
}
process.stdout.write(JSON.stringify(out));
"""

pytestmark = pytest.mark.skipif(NODE is None, reason="needs Node.js to run the web UI's script")


def _reduce(tmp_path: Path, events: list[dict]) -> list[list[str]]:
    (tmp_path / "harness.js").write_text(HARNESS, encoding="utf-8")
    (tmp_path / "events.json").write_text(json.dumps(events), encoding="utf-8")
    run = subprocess.run([NODE, str(tmp_path / "harness.js"), str(AGENT_JS), str(tmp_path / "events.json")],
                         capture_output=True, text=True, timeout=60)
    assert run.returncode == 0, run.stderr
    return json.loads(run.stdout)


def _delta(text: str, sid: str = "ses_1") -> dict:
    return {"event": "agent/delta", "session_id": sid, "agent": "copilot", "text": text}


def _revision(sid: str = "ses_1") -> dict:
    return {"event": "agent/revision", "session_id": sid, "agent": "copilot", "unverified": ["100"]}


ORIGINAL = ["All steps complete. Here's the full re-plan.\n\n", "**Next steps**: ...or adjust service level)?"]
REVISED = ["## ✅ CA Store CA_3 — Complete 12-Week Re-Plan\n\n", "**Next steps**: ...or adjust service level)?"]
FINAL = "".join(REVISED) + "\n\n⚠️ Unverified numbers (not found in any tool output): 100"
PRESENT = [
    {"event": "tools/pre-execute", "session_id": "ses_1", "tool": "present", "call_id": "c1", "args": {"view": "forecast"}},
    {"event": "tool/result", "session_id": "ses_1", "tool": "present", "call_id": "c1", "is_error": False, "summary": {"view": "forecast"}},
]
TURN_END = {"event": "turn/end", "session_id": "ses_1", "agent": "copilot", "text": FINAL, "steps": 3, "tool_calls": 1,
            "verification": {"total": 3, "verified": 2, "unverified": ["100"], "ok": False}, "error": None, "artifacts": []}


def test_verifier_rewrite_replaces_the_streamed_answer(tmp_path: Path) -> None:
    events = PRESENT + [_delta(t) for t in ORIGINAL] + [_revision()] + [_delta(t) for t in REVISED] + [TURN_END]
    snaps = _reduce(tmp_path, events)
    n = len(PRESENT) + len(ORIGINAL)
    assert snaps[n - 1] == ["step", "visual", "text:" + "".join(ORIGINAL)]
    assert snaps[n] == ["step", "visual"]  # the answer the verifier rejected is gone, the step and its chart stay
    while_streaming = snaps[n + len(REVISED)]
    assert while_streaming == ["step", "visual", "text:" + "".join(REVISED)]
    assert "level)?## ✅" not in json.dumps(while_streaming, ensure_ascii=False)
    assert snaps[-1] == ["step", "visual", "text:" + FINAL]


def test_revision_of_another_session_or_after_the_turn_is_ignored(tmp_path: Path) -> None:
    events = [_delta("".join(ORIGINAL)), _revision(sid="ses_other"), TURN_END, _revision()]
    snaps = _reduce(tmp_path, events)
    assert snaps[1] == ["text:" + "".join(ORIGINAL)]  # another conversation's rewrite does not touch this one
    assert snaps[-1] == snaps[-2] == ["text:" + FINAL]  # a finished turn keeps its final answer
