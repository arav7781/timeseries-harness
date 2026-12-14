import json

from pydantic import BaseModel

from tsharness.core.tools.definition import Risk, ToolResult, tool
from tsharness.llm.scripted import last_tool_result


class AddArgs(BaseModel):
    a: float
    b: float


@tool("add_numbers", risk=Risk.COMPUTE, concurrency_safe=True)
def add_numbers(args: AddArgs, run) -> ToolResult:
    """Add two numbers."""
    return ToolResult(summary={"sum": args.a + args.b})


class WriteArgs(BaseModel):
    target: str


@tool("write_back", risk=Risk.WRITE)
def write_back(args: WriteArgs, run) -> ToolResult:
    """Pretend to write to a warehouse."""
    return ToolResult(summary={"written": args.target})


def _session(h, agent="tester"):
    from tsharness.core.agent.agent import AgentDefinition

    h.ctx.agents.register(AgentDefinition(name=agent, tools=["add_numbers", "write_back"], max_steps=5, prompt="test"))
    return h.ctx.sessions.create(agent=agent)


async def test_tool_loop_and_numeric_verification(make_harness):
    script = [
        {"tool_calls": [{"name": "add_numbers", "arguments": {"a": 1200.5, "b": 3300.25}}]},
        lambda opts: {"text": f"The total is {last_tool_result(opts)['sum']:.2f} units."},
    ]
    h = make_harness(script=script)
    h.ctx.tools.register(add_numbers)
    h.ctx.tools.register(write_back)
    s = _session(h)
    res = await h.ctx.agents.run_turn(s, "add them")
    assert "4500.75" in res.text
    assert res.verification["ok"] is True
    assert res.tool_calls == 1
    types = [e.type for e in s.events]
    assert types.count("tool_result") == 1 and "verification" in types


async def test_hallucinated_number_is_flagged_after_revision(make_harness):
    script = [
        {"tool_calls": [{"name": "add_numbers", "arguments": {"a": 1, "b": 2}}]},
        {"text": "Demand will be 98765 units next week."},
        {"text": "Demand will be 87654 units."},  # revision still invents a number
    ]
    h = make_harness(script=script)
    h.ctx.tools.register(add_numbers)
    h.ctx.tools.register(write_back)
    res = await h.ctx.agents.run_turn(_session(h), "forecast")
    assert res.verification["ok"] is False
    assert "Unverified numbers" in res.text


async def test_write_tool_requires_approval(make_harness):
    script = [
        {"tool_calls": [{"name": "write_back", "arguments": {"target": "dw.forecast"}}]},
        {"text": "Write-back needs approval."},
    ]
    h = make_harness(script=script, mode="auto_deny")
    h.ctx.tools.register(add_numbers)
    h.ctx.tools.register(write_back)
    s = _session(h)
    await h.ctx.agents.run_turn(s, "save it")
    tr = [e for e in s.events if e.type == "tool_result"][0]
    assert tr.data["is_error"] and "APPROVAL" in tr.data["content"]

    # an interactive handler approves
    h.ctx.approvals.policy.mode = "interactive"
    h.ctx.approvals.set_handler(lambda req: True)
    h.ctx.state["scripted_adapters"]["scripted"].push(
        {"tool_calls": [{"name": "write_back", "arguments": {"target": "dw.forecast"}}]}, {"text": "Saved."}
    )
    await h.ctx.agents.run_turn(s, "save it again")
    last = [e for e in s.events if e.type == "tool_result"][-1]
    assert not last.data["is_error"] and json.loads(last.data["content"])["written"] == "dw.forecast"


async def test_unknown_tool_and_bad_args_are_reported_to_model(make_harness):
    script = [
        {"tool_calls": [{"name": "rm_rf", "arguments": {}}, {"name": "add_numbers", "arguments": {"a": "x"}}]},
        {"text": "ok"},
    ]
    h = make_harness(script=script)
    h.ctx.tools.register(add_numbers)
    h.ctx.tools.register(write_back)
    s = _session(h)
    await h.ctx.agents.run_turn(s, "go")
    contents = [e.data["content"] for e in s.events if e.type == "tool_result"]
    assert "UNKNOWN_TOOL" in contents[0]
    assert "INVALID_ARGUMENTS" in contents[1]


async def test_compaction_keeps_handles(make_harness):
    from tsharness.core.agent.compaction import compact
    from tsharness.core.session.derive import derive_messages

    h = make_harness()
    s = h.ctx.sessions.create()
    for i in range(6):
        s.append("user_message", {"text": f"q{i}"})
        s.append("assistant_message", {"text": "", "tool_calls": [{"id": f"c{i}", "name": "t", "arguments": "{}"}]})
        s.append("tool_result", {"tool_call_id": f"c{i}", "name": "t", "content": json.dumps({"x": i}), "artifacts": [f"ds_{i:010d}"]})
    assert compact(s, keep_last_steps=2)
    msgs = derive_messages(s, "sys")
    assert "ds_0000000000" in msgs[1].content
    # tool results are never orphaned: every tool message follows an assistant message with tool calls
    for i, m in enumerate(msgs):
        if m.role == "tool":
            j = i - 1
            while msgs[j].role == "tool":
                j -= 1
            assert msgs[j].role == "assistant" and msgs[j].tool_calls


def test_verifier_notice_stays_in_its_turn():
    """A verifier notice sits between the rejected answer and its revision; it must not be glued onto the next question
    (the model would read the critique as coming from the user and apologize in its next answer)."""
    from tsharness.core.session.derive import derive_messages
    from tsharness.core.session.log import SessionStore

    s = SessionStore(None).create()
    s.append("user_message", {"text": "q1"})
    s.append("assistant_message", {"text": "answer with 123", "tool_calls": []})
    s.append("notice", {"text": "Numeric verification failed for: 123."})
    s.append("assistant_message", {"text": "answer", "tool_calls": [], "revision": True})
    s.append("user_message", {"text": "q2"})
    msgs = derive_messages(s, "sys")
    assert [m.role for m in msgs] == ["system", "user", "assistant", "user", "assistant", "user"]
    assert "Numeric verification failed" in msgs[3].content
    assert msgs[-1].content == "q2"
    # a notice still pending at the end (the revision request itself) is the last message
    s.append("assistant_message", {"text": "answer with 456", "tool_calls": []})
    s.append("notice", {"text": "Numeric verification failed for: 456."})
    assert derive_messages(s, "sys")[-1].content.endswith("456.")


def test_verifier_skips_written_dates():
    from tsharness.core.verify.numeric_verifier import extract_claims, verify_text

    vals = [c.value for c in extract_claims("transfer 59.7 units (arrives May 30), stockout moves from 15 July to Jun 24, 2016; we may 45 later")]
    assert 59.7 in vals and 45 in vals and 30 not in vals and 15 not in vals and 24 not in vals
    rep = verify_text("Rebalance 59.7 units, arrives May 30.", ['{"qty": 59.7, "arrives": "2016-05-30"}'])
    assert rep.ok and rep.verified == 1


def test_narration_numbers_are_checked(make_harness):
    """Numbers the model writes next to a tool call are shown to the user, so they are verified too."""
    import asyncio

    h = make_harness(script=[
        {"text": "Total value is 999,999.5 across the POs.", "tool_calls": [{"name": "echo_n", "arguments": {}}]},
        {"text": "Done: 42.5 units."},
    ])

    class A(BaseModel):
        pass

    @tool("echo_n", risk=Risk.READ)
    def echo_n(args: A, run) -> ToolResult:
        return ToolResult(summary={"units": 42.5})

    async def go():
        await h.start()
        h.ctx.tools.register(echo_n)
        s = h.ctx.sessions.create()
        return await h.ctx.agents.run_turn(s, "go")

    r = asyncio.run(go())
    assert "999,999.5" in r.verification["unverified"] and r.verification["verified"] >= 1
