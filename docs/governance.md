# Governance

An agent that changes data or talks to suppliers needs controls that hold even when the model is wrong. The harness
has five: an approval policy, guardrails enforced in code, agent profiles with autonomy levels, a hash-chained audit
trail, and a numeric verifier.

## The approval policy

Every tool has a risk class, and the policy decides what each class may do:

```yaml
patch:
  - id: core.tools
    config:
      policy:
        mode: interactive            # interactive | auto_approve | auto_deny
        allow_risks: [read, compute] # run without asking
        ask_risks: [write, external] # ask a person first
        deny_risks: []               # never run
        ask_tags: [destructive]      # ask for these tags whatever the risk
        tool_overrides: {}           # e.g. {write_back: deny, update_exception: allow}
        timeout_s: 600               # how long a request waits for an answer
```

| Mode | What happens to a request for approval |
|---|---|
| `interactive` | It goes to the attached interface: a prompt in the CLI, a card in the web UI, or `/api/approvals`. If nobody answers within `timeout_s`, it is rejected. |
| `auto_approve` | It is approved at once. Use this for trusted pipelines only. Guardrail escalations still need a person. |
| `auto_deny` | It is rejected at once. Use this for read-only automation. |

On the command line, `tsh run … --yes` and `tsh call … --yes` approve write steps for that one command.

The MCP server hides `write` and `external` tools unless it is started with `--allow-write`. With that flag, the MCP
client counts as the person approving its own calls. Guardrail escalations are still refused, because an MCP client
cannot sign an approval in the audit trail.

The write tools include:

- `write_back` and `lake_publish_gold`;
- `approve_purchase_orders` and `release_invoices`;
- `schedule_job`, `run_job_now`, `pause_job` and `delete_job`;
- `add_rule`, `remove_rule`, `create_agent_profile` and `set_autonomy`;
- `update_exception`.

`send_documents` is the one `external` tool. [Tools](tools.md) lists the risk class of every tool.

## Guardrails

A guardrail is a rule checked in code before a tool runs (on the `tools/guard` event). It can block the call (`deny`)
or send it to a person (`ask`), but it can never allow a call that the policy would stop. An escalation by a guardrail
always needs a person, even in `auto_approve` mode. A call blocked by a guardrail fails with `GUARDRAIL_BLOCKED` and
the reason.

Guardrails usually come from agent profiles, as described in the next section.

## Agent profiles and autonomy

An agent profile describes an agent in plain language:

```yaml
name: po-approver
description: Reviews and approves replenishment purchase orders generated from the plan.
intent: Keep shelves supplied at the target service level without over-buying.
objectives:
  - Every recommended order is placed with a contracted supplier at contract terms.
tasks:
  - Draft POs from the latest inventory policy (draft_purchase_orders).
decisions:
  - Approve POs that pass validation.
rules:
  - Escalate any purchase order above $25,000 to a human
  - Only order from contracted suppliers
  - Never approve a PO with validation errors
  - Ask before sending anything to partners
  - Explain every hold in one sentence a buyer can act on
autonomy: assisted
tools: [draft_purchase_orders, validate_purchase_orders, approve_purchase_orders, send_documents, open_case]
```

The profile becomes the agent's instructions, and the harness also compiles each rule it recognises into a guardrail:

| Rule | Guardrail |
|---|---|
| *Escalate any purchase order above $25,000 to a human* | `approve_purchase_orders` asks when the value exceeds 25,000 |
| *Only order from contracted suppliers* | Denies approval of orders with lines that have no supplier contract |
| *Never approve a PO with validation errors* | Denies approval when validation found errors |
| *Ask before sending anything to partners* | `send_documents` always asks |
| *Explain every hold in one sentence a buyer can act on* | None: this rule stays in the instructions only |

The harness also recognises rules that exclude a named supplier, forbid deletes, forbid publishing or write-back, and
hold invoices that failed the three-way match. A rule that does not compile is reported as *not enforced*, so nobody
mistakes a sentence for a control.

The autonomy level decides which actions run without a person:

| Level | Behaviour |
|---|---|
| `supervised` | Every action needs a person's approval; the agent prepares and recommends |
| `assisted` | Internal actions within the guardrails run on their own; anything sent outside needs approval |
| `autonomous` | All actions within the guardrails run on their own; a guardrail hit still goes to a person |

The harness keeps trust metrics for each agent: how many of its recommendations people approved or rejected, and how
often guardrails stopped it. After 20 reviewed decisions it recommends a level:

- If 95% or more were approved and no guardrail was hit, it recommends one level more autonomy.
- If fewer than 80% were approved, it recommends one level less.

Changing the level (`set_autonomy`) is itself a write action, so it needs approval and is recorded in the audit trail.

Four example profiles come with the harness: `po-approver`, `invoice-clerk`, `disruption-responder` and
`serialization-investigator`. To create your own, use `create_agent_profile`, or simply describe the agent to the
copilot. Run a task with a profile using `run_agent_profile`, or with `tsh chat --agent <profile>`.

## Automation rules

An automation rule says: *when this event happens and these conditions hold, run this tool, playbook, agent or case*.
Use `add_rule`, `list_rules` and `remove_rule` to manage rules. The actions a rule starts go through the same policy
and guardrails as any other call.

## The audit trail

The trail is the file `.tsh/governance/audit.jsonl`. These entries are appended to it:

- every tool call, except successful `read` calls (set `audit_reads: true` on the `governance` plugin to include them);
- every approval decision and guardrail verdict;
- changes to agent profiles and autonomy levels;
- cluster installs and uninstalls.

Each record contains the hash of the previous record, and its own hash covers its whole content. If a record is edited, deleted or reordered, the chain breaks.

- `tsh audit` shows the latest records and checks the chain.
- `audit_trail` lets the agent search the trail by actor, tool or time, and verify it.
- `/api/audit` returns the trail over REST.

Large values are stored as a hash and a length, and known secrets are redacted.

## The numeric verifier

Every final answer is checked number by number against the tool results of its conversation; see
[Architecture](architecture.md#the-numeric-verifier). The answer shows a badge, such as *39/39 numbers traced to tool
output*, and lists any number that could not be traced. With `strict_numbers` on (the default), the agent must rewrite
an answer that contains untraced numbers.

## The knowledge base

`add_knowledge` stores policies, SOPs and decision criteria, and `search_knowledge` finds them, so the agent can cite
your own rules. Search uses TF-IDF. If an embeddings endpoint is configured on the `knowledge` plugin, the score also
uses embedding similarity.
