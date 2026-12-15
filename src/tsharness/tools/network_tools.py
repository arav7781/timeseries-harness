"""Execution-layer tools: trading partners, B2B documents (X12 / EDIFACT / EPCIS), procure-to-pay, order-to-cash,
disruption response, serialization verification, cases and the control tower. Plan and execution share one
harness: POs are checked against the forecast and inventory policy, measured supplier lead times flow back into
safety stock, and disruptions are assessed on the same time-phased projection."""

from __future__ import annotations

import io
import json
from collections import Counter, defaultdict
from datetime import date
from pathlib import Path
from typing import Any, Literal

import pandas as pd
from pydantic import BaseModel, Field

from tsharness.core.tools.definition import Risk, ToolResult, ToolRunContext, tool
from tsharness.kernel.context import Context
from tsharness.kernel.plugin import Plugin
from tsharness.network.disruption import (
    DISRUPTION_TYPES,
    MITIGATIONS,
    Disruption,
    MitigationConfig,
    assess,
    open_supply,
)
from tsharness.network.edi import EdiError, detect_format, parse_any, write_edifact, write_x12
from tsharness.network.o2c import (
    PROMISE_STATUS,
    acknowledgements,
    atp_table,
    promise_orders,
    summarize_promises,
)
from tsharness.network.objects import DOC_DESCRIPTIONS, DocType, Document
from tsharness.network.p2p import (
    MATCH_CHECKS,
    PO_CHECKS,
    P2PConfig,
    draft_purchase_orders,
    receipts_from_frame,
    three_way_match,
    validate_po,
)
from tsharness.network.registry import DocumentStore, Partner, PartnerRegistry, normalize_items
from tsharness.network.scorecard import METRIC_DESCRIPTIONS, lead_time_overrides, partner_scorecards
from tsharness.network.serialization import SERIAL_CHECKS, verify
from tsharness.network.work import CASE_TYPES, WorkQueue
from tsharness.tools._common import bottom_forecast, records

CUSTOMER_ROLES = {"customer", "wholesaler", "dispenser"}


class NetworkService:
    """``ctx.network``: registry + document store + work queue + latest check results."""

    def __init__(self, root: Path, emit: Any, buyer_id: str = "BUYER", p2p: P2PConfig | None = None) -> None:
        self._emit = emit
        self._load(root, buyer_id, p2p)

    def reset(self) -> Path | None:
        """Start from an empty network (the demo uses this so a re-run does not pile onto the previous run). The old
        state is moved to ``<home>/archive/<name>_<timestamp>``, never deleted. Returns the archive path."""
        import shutil
        import time

        archived = None
        if self.root.exists() and any(self.root.iterdir()):
            archived = self.root.parent / "archive" / f"{self.root.name}_{time.strftime('%Y%m%d_%H%M%S')}"
            archived.parent.mkdir(parents=True, exist_ok=True)
            shutil.move(str(self.root), str(archived))
        self._load(self.root, self.buyer_id, self.p2p)
        return archived

    def _load(self, root: Path, buyer_id: str, p2p: P2PConfig | None) -> None:
        emit = self._emit
        self.root = root
        self.registry = PartnerRegistry(root / "partners.json")
        self.store = DocumentStore(root / "documents", on_event=emit)
        self.work = WorkQueue(root / "cases.json", on_event=emit)
        self.outbox = root / "outbox"
        self.buyer_id = buyer_id
        self.p2p = p2p or P2PConfig(buyer_id=buyer_id)
        # latest check results survive restarts (a held invoice must stay held after a redeploy)
        self._checks_path = root / "checks.json"
        self._promised_path = root / "promised.parquet"
        saved = json.loads(self._checks_path.read_text()) if self._checks_path.exists() else {}
        self.validations: dict[str, dict[str, Any]] = saved.get("validations", {})
        self.matches: dict[str, dict[str, Any]] = saved.get("matches", {})
        self.promised = pd.read_parquet(self._promised_path) if self._promised_path.exists() else pd.DataFrame(columns=["item", "date", "qty"])

    def save_checks(self) -> None:
        self.root.mkdir(parents=True, exist_ok=True)
        tmp = self._checks_path.with_suffix(".tmp")
        tmp.write_text(json.dumps({"validations": self.validations, "matches": self.matches}, default=str))
        tmp.replace(self._checks_path)

    def save_promised(self) -> None:
        self.root.mkdir(parents=True, exist_ok=True)
        df = self.promised.copy()
        df["date"] = pd.to_datetime(df["date"])
        df["qty"] = df["qty"].astype(float)
        df["item"] = df["item"].astype(str)
        df.to_parquet(self._promised_path, index=False)

    def our_glns(self) -> set[str]:
        me = self.registry.get(self.buyer_id)
        return {me.identifiers["gln"]} if me and me.identifiers.get("gln") else set()

    def classify(self, d: Document) -> Document:
        """An inbound 850 from a customer is a customer order (order-to-cash), not our purchase order."""
        if d.doc_type == DocType.PURCHASE_ORDER and d.sender != self.buyer_id:
            p = self.registry.get(d.sender)
            if p is not None and CUSTOMER_ROLES & set(p.roles):
                data = d.model_dump(exclude={"doc_id"})
                data["doc_type"] = DocType.CUSTOMER_ORDER
                return Document(**data)
        return d


def _po_facts(net: NetworkService) -> Any:
    def facts(args: Any, ctx: Any) -> dict[str, Any]:
        docs = [net.store.get(i) for i in getattr(args, "doc_ids", []) if i in net.store._docs]  # noqa: SLF001
        vals = [net.validations.get(d.doc_id, {}) for d in docs]
        non_contract = 0
        for d in docs:
            p = net.registry.get(d.receiver)
            non_contract += sum(1 for ln in d.lines if p is None or p.term_for(ln.item, ln.gtin) is None)
        return {"value": round(sum(d.value for d in docs), 2), "max_po_value": max((d.value for d in docs), default=0.0),
                "partners": sorted({d.receiver if d.sender == net.buyer_id else d.sender for d in docs}),
                "documents": len(docs), "non_contract_lines": non_contract,
                "validation_errors": sum(1 for v in vals for f in v.get("findings", []) if f["severity"] == "error"),
                "held": sum(1 for d in docs if d.doc_type == DocType.INVOICE and net.matches.get(d.doc_id, {}).get("decision") != "pay")}
    return facts


class NetworkPlugin(Plugin):
    name = "network"
    inject = ("tools", "artifacts")
    optional = ("exceptions",)
    provides = ("network",)
    description = ("Trading-partner network and execution: X12/EDIFACT/EPCIS documents, procure-to-pay (PO validation, "
                   "3-way match), order-to-cash (ATP promising), disruption response, serialization checks, cases.")

    class Config(BaseModel):
        root: str | None = Field(default=None, description="State folder (default <home>/network)")
        buyer_id: str = "BUYER"
        p2p: P2PConfig = Field(default_factory=P2PConfig)
        mitigation: MitigationConfig = Field(default_factory=MitigationConfig)
        customer_priority: dict[str, int] = Field(default_factory=dict)

    def apply(self, ctx: Context, config: Config) -> None:
        store = ctx.artifacts
        root = Path(config.root) if config.root else Path(ctx.state.get("home", ".tsh")) / "network"
        net = NetworkService(root, lambda ev, p: ctx.events.emit_nowait(ev, p), config.buyer_id, config.p2p)
        ctx.provide("network", net)
        facts = _po_facts(net)

        def actor(run: ToolRunContext) -> str:
            return f"agent:{run.agent}" if run.agent and run.agent not in ("playbook",) else (run.agent or "user")

        # ---- overview / partners -------------------------------------------------------------------------------
        @tool("network_overview", risk=Risk.READ, concurrency_safe=True)
        def network_overview(args: BaseModel, run: ToolRunContext) -> ToolResult:
            """Snapshot of the trading network: partners by role, documents by type, open POs, invoices on hold,
            serialized events and active cases."""
            roles = Counter(r for p in net.registry.list() for r in p.roles)
            sup = open_supply(net.store)
            held = [m for m in net.matches.values() if m["decision"] == "hold"]
            return ToolResult(summary={"partners": dict(roles), **net.store.stats(),
                                       "open_po_lines": int(len(sup)), "open_po_value": round(float((sup["qty"] * sup["unit_price"].fillna(0)).sum()), 2) if len(sup) else 0.0,
                                       "invoices_on_hold": len(held), "value_on_hold": round(sum(m["amount"] for m in held), 2),
                                       "cases": net.work.stats(), "document_types": DOC_DESCRIPTIONS})

        class PartnerArgs(BaseModel):
            partner: dict[str, Any] | None = Field(default=None, description="Partner fields: id, name, roles, identifiers{gln,x12,edifact}, channel, terms[...]")
            source: str | None = Field(default=None, description="Or a JSON file with a list of partners")

        @tool("register_partner", risk=Risk.COMPUTE, tags=("master_data",))
        def register_partner(args: PartnerArgs, run: ToolRunContext) -> ToolResult:
            """Add or update trading partners (identifiers used to recognise their documents, channel, contract
            terms: price, MOQ, pack size, lead time, capacity)."""
            items: list[dict[str, Any]] = []
            if args.source:
                items = json.loads(Path(args.source).expanduser().read_text())
            if args.partner:
                items.append(args.partner)
            saved = [net.registry.upsert(Partner.model_validate(d)) for d in items]
            return ToolResult(summary={"registered": [p.id for p in saved], "total_partners": len(net.registry.list())})

        class ListPartnerArgs(BaseModel):
            role: str | None = None

        @tool("list_partners", risk=Risk.READ, concurrency_safe=True)
        def list_partners(args: ListPartnerArgs, run: ToolRunContext) -> ToolResult:
            """List trading partners with roles, channel, status and number of contracted items."""
            return ToolResult(summary={"partners": [{"id": p.id, "name": p.name, "roles": p.roles, "channel": p.channel, "status": p.status,
                                                     "country": p.country, "items_contracted": len(p.terms), "identifiers": p.identifiers}
                                                    for p in net.registry.list(args.role)]})

        # ---- documents ----------------------------------------------------------------------------------------
        class IngestArgs(BaseModel):
            source: str | None = Field(default=None, description="File or folder: X12, EDIFACT, EPCIS JSON, canonical JSON, receipts CSV")
            text: str | None = Field(default=None, description="Or raw document text")
            pattern: str = "*"

        @tool("ingest_documents", risk=Risk.COMPUTE, timeout_s=1800)
        def ingest_documents(args: IngestArgs, run: ToolRunContext) -> ToolResult:
            """Ingest B2B documents in any supported format. Each file's format is detected, mapped to canonical
            objects (PO, acknowledgement, ship notice, invoice, receipt, customer order, EPCIS event), partners are
            recognised by their identifiers, our item ids are filled from GTIN / vendor codes, and object events
            fire so automation rules can react."""
            blobs: list[tuple[str, str]] = []
            if args.text:
                blobs.append(("inline", args.text))
            if args.source:
                src = Path(args.source).expanduser()
                files = sorted(f for f in src.rglob(args.pattern) if f.is_file()) if src.is_dir() else [src]
                blobs.extend((str(f), f.read_text(errors="replace")) for f in files)
            counts: Counter[str] = Counter()
            formats: Counter[str] = Counter()
            new, updated, events_new = 0, 0, 0
            errors, briefs = [], []
            unresolved: set[str] = set()
            for name, raw in blobs:
                try:
                    fmt = detect_format(raw)
                    if fmt == "csv":
                        docs, evs = receipts_from_frame(pd.read_csv(Path(name)) if name != "inline" else pd.read_csv(io.StringIO(raw)), net.buyer_id), []
                    else:
                        fmt, docs, evs = parse_any(raw, net.registry.resolver())
                except (EdiError, ValueError, KeyError, json.JSONDecodeError) as e:
                    errors.append({"file": name, "error": str(e)[:300]})
                    continue
                formats[fmt] += 1
                for d in normalize_items([net.classify(d) for d in docs], net.registry):
                    _, is_new = net.store.add(d)
                    new += int(is_new)
                    updated += int(not is_new)
                    counts[d.doc_type.value] += 1
                    if net.registry.get(d.sender) is None:
                        unresolved.add(d.sender)
                    unresolved.update(ln.gtin or ln.vendor_item or "?" for ln in d.lines if not ln.item)
                    if len(briefs) < 15:
                        briefs.append(d.brief())
                if evs:
                    events_new += net.store.add_events(evs)
            return ToolResult(summary={"files": len(blobs), "formats": dict(formats), "documents": dict(counts), "new": new, "updated_or_duplicate": updated,
                                       "epcis_events_new": events_new, "errors": errors[:20], "unresolved_identifiers": sorted(unresolved)[:20],
                                       "sample": briefs, "store": net.store.stats()})

        class ListDocArgs(BaseModel):
            doc_type: Literal["purchase_order", "po_ack", "asn", "invoice", "receipt", "inventory_advice", "customer_order"] | None = None
            partner: str | None = None
            ref_po: str | None = None
            status: str | None = None
            doc_id: str | None = Field(default=None, description="Return one document with its lines")
            limit: int = Field(default=30, ge=1, le=500)

        @tool("list_documents", risk=Risk.READ, concurrency_safe=True)
        def list_documents(args: ListDocArgs, run: ToolRunContext) -> ToolResult:
            """Find B2B documents (by type, partner, PO, status) or show one document with its lines."""
            if args.doc_id:
                d = net.store.get(args.doc_id)
                return ToolResult(summary={"document": json.loads(d.model_dump_json()), "validation": net.validations.get(d.doc_id),
                                           "match": net.matches.get(d.doc_id)})
            docs = net.store.find(args.doc_type, partner=args.partner, ref_po=args.ref_po, status=args.status)
            return ToolResult(summary={"count": len(docs), "documents": [d.brief() for d in docs[-args.limit:]]})

        # ---- procure-to-pay ------------------------------------------------------------------------------------
        def _policy_and_fc(policy_handle: str | None, forecast_handle: str | None) -> tuple[pd.DataFrame | None, pd.DataFrame | None]:
            pol = store.get_frame(policy_handle) if policy_handle else None
            fc = bottom_forecast(store, forecast_handle) if forecast_handle else None
            return pol, fc

        def _validate(docs: list[Document], pol: pd.DataFrame | None, fc: pd.DataFrame | None) -> list[dict[str, Any]]:
            used = 0.0
            out = []
            for d in docs:
                v = validate_po(d, net.registry, net.store, policy=pol, forecast_weekly=fc, cfg=net.p2p, budget_used=used)
                used += d.value if v["decision"] != "reject" else 0.0
                net.validations[d.doc_id] = v
                net.store.set_status(d.doc_id, {"approve": "validated", "needs_review": "needs_review", "reject": "rejected_by_checks"}[v["decision"]]) \
                    if d.status in ("draft", "validated", "needs_review", "rejected_by_checks") else None
                out.append({**v, "doc_id": d.doc_id})
            net.save_checks()
            return out

        class DraftArgs(BaseModel):
            policy_handle: str = Field(description="Inventory policy from compute_inventory_policy")
            forecast_handle: str | None = Field(default=None, description="Forecast used for excess-cover checks")
            issue_date: date | None = None

        @tool("draft_purchase_orders", risk=Risk.COMPUTE)
        def draft_purchase_orders_t(args: DraftArgs, run: ToolRunContext) -> ToolResult:
            """Turn the inventory policy's recommended orders into draft POs, one per preferred supplier and
            location (MOQ and case-pack rounding from the contract), and validate each draft."""
            pol, fc = _policy_and_fc(args.policy_handle, args.forecast_handle)
            assert pol is not None
            n0 = len(net.store.find(DocType.PURCHASE_ORDER)) + 1
            sup = open_supply(net.store)
            open_qty: dict[tuple[str, str | None], float] = defaultdict(float)
            for r in sup.itertuples(index=False):
                open_qty[(str(r.item), r.location)] += float(r.qty)
            docs, unsourced = draft_purchase_orders(pol, net.registry, today=args.issue_date, buyer=net.buyer_id, start_no=n0,
                                                    open_qty=dict(open_qty))
            for d in docs:
                d.extra["policy_handle"] = args.policy_handle
                net.store.add(d)
            res = _validate(docs, pol, fc)
            return ToolResult(summary={"drafts": len(docs), "value": round(sum(d.value for d in docs), 2),
                                       "decisions": dict(Counter(r["decision"] for r in res)), "not_ordered": unsourced[:20],
                                       "open_supply_netted_units": round(float(sup["qty"].sum()), 1) if len(sup) else 0.0,
                                       "pos": [{k: r[k] for k in ("doc_id", "po", "supplier", "value", "lines", "decision")} |
                                               {"findings": [f["code"] for f in r["findings"]]} for r in res],
                                       "checks": PO_CHECKS, "next": "approve_purchase_orders(doc_ids=[...]) then send_documents"})

        class ValidateArgs(BaseModel):
            doc_ids: list[str] | None = Field(default=None, description="Default: all draft / needs_review POs")
            policy_handle: str | None = None
            forecast_handle: str | None = None
            open_cases: bool = False

        @tool("validate_purchase_orders", risk=Risk.COMPUTE)
        def validate_purchase_orders(args: ValidateArgs, run: ToolRunContext) -> ToolResult:
            """Check POs against contract terms (price, MOQ, pack, lead time, capacity), the demand plan (over/under
            buy vs recommended order, weeks of cover), duplicates, budget and the auto-approval limit."""
            pol, fc = _policy_and_fc(args.policy_handle, args.forecast_handle)
            docs = [net.store.get(i) for i in args.doc_ids] if args.doc_ids else \
                [d for d in net.store.find(DocType.PURCHASE_ORDER) if d.status in ("draft", "needs_review")]
            res = _validate(docs, pol, fc)
            cases = []
            if args.open_cases:
                for r in res:
                    if r["decision"] != "approve":
                        c, new = net.work.open(title=f"PO {r['po']} to {r['supplier']}: {r['decision']}", type="po_review",
                                               priority="P2" if r["decision"] == "reject" else "P3", partner=r["supplier"], links=[r["doc_id"]],
                                               dedupe_key=f"po_review:{r['doc_id']}", actor=actor(run),
                                               description="; ".join(f"{f['code']}: {f['message']}" for f in r["findings"]))
                        if new:
                            cases.append(c.id)
            return ToolResult(summary={"validated": len(res), "decisions": dict(Counter(r["decision"] for r in res)), "results": res[:30],
                                       "cases_opened": cases})

        class ApproveArgs(BaseModel):
            doc_ids: list[str]
            note: str | None = None
            override_reason: str | None = Field(default=None, description="Required to approve POs whose checks found errors")

        @tool("approve_purchase_orders", risk=Risk.WRITE, tags=("decision",), facts=facts)
        def approve_purchase_orders(args: ApproveArgs, run: ToolRunContext) -> ToolResult:
            """Approve POs for sending. POs whose validation found errors need an override reason. This is a
            business decision: it goes through approvals / agent guardrails and is written to the audit trail."""
            done, refused = [], []
            for i in args.doc_ids:
                d = net.store.get(i)
                v = net.validations.get(i)
                errs = [f["code"] for f in (v or {}).get("findings", []) if f["severity"] == "error"]
                if errs and not args.override_reason:
                    refused.append({"doc_id": i, "po": d.number, "reason": f"validation errors {errs}; give override_reason"})
                    continue
                net.store.set_status(i, "approved", approved_by=actor(run), approval_note=args.note, override_reason=args.override_reason)
                done.append({"doc_id": i, "po": d.number, "supplier": d.receiver, "value": round(d.value, 2)})
            return ToolResult(summary={"approved": done, "refused": refused, "approved_value": round(sum(x["value"] for x in done), 2)},
                              is_error=bool(refused) and not done)

        class SendArgs(BaseModel):
            doc_ids: list[str]

        @tool("send_documents", risk=Risk.EXTERNAL, tags=("external_write",), facts=facts)
        def send_documents(args: SendArgs, run: ToolRunContext) -> ToolResult:
            """Send approved documents to partners in their channel format (X12 / EDIFACT / JSON) via the outbox.
            Goes outside the company, so it always needs approval unless an agent is trusted to do it."""
            sent, refused = [], []
            for i in args.doc_ids:
                d = net.store.get(i)
                if d.doc_type == DocType.PURCHASE_ORDER and d.status != "approved":
                    refused.append({"doc_id": i, "reason": f"status is {d.status}; approve first"})
                    continue
                to = d.receiver
                p = net.registry.get(to)
                me = net.registry.get(net.buyer_id)
                ch = p.channel if p else "json"
                if ch == "edifact":
                    raw, ext = write_edifact(d, (me.identifiers.get("edifact") if me else net.buyer_id) or net.buyer_id, p.identifiers.get("edifact", to)), "edi"  # type: ignore[union-attr]
                elif ch == "x12":
                    raw, ext = write_x12(d, (me.identifiers.get("x12") if me else net.buyer_id) or net.buyer_id, p.identifiers.get("x12", to)), "x12"  # type: ignore[union-attr]
                else:
                    raw, ext = d.model_dump_json(indent=1), "json"
                out = net.outbox / to / f"{d.doc_type.value}_{d.number}.{ext}"
                out.parent.mkdir(parents=True, exist_ok=True)
                out.write_text(raw)
                net.store.set_status(i, "sent", sent_by=actor(run), sent_file=str(out))
                sent.append({"doc_id": i, "number": d.number, "partner": to, "format": ch, "file": str(out)})
            return ToolResult(summary={"sent": sent, "refused": refused}, is_error=bool(refused) and not sent)

        class MatchArgs(BaseModel):
            doc_ids: list[str] | None = Field(default=None, description="Invoices to match (default: all not yet matched or awaiting receipt)")
            ref_pos: list[str] | None = Field(default=None, description="(Re)match the invoices of these POs, e.g. after a goods receipt")
            open_cases: bool = True

        @tool("match_invoices", risk=Risk.COMPUTE)
        def match_invoices(args: MatchArgs, run: ToolRunContext) -> ToolResult:
            """3-way match invoices against PO, ship notice and goods receipt (price, quantity, duplicates). Holds
            get a case that is shared with the supplier so they can respond in the same thread."""
            if args.doc_ids:
                invs = [net.store.get(i) for i in args.doc_ids]
            elif args.ref_pos:
                invs = [d for po in args.ref_pos if po for d in net.store.find(DocType.INVOICE, ref_po=po)]
            else:
                invs = [d for d in net.store.find(DocType.INVOICE)
                        if d.doc_id not in net.matches or net.matches[d.doc_id]["decision"] == "awaiting_receipt"]
            res, cases, resolved = [], [], []
            for inv in invs:
                prev = net.matches.get(inv.doc_id, {}).get("decision")
                m = three_way_match(net.store, net.registry, inv)
                net.matches[inv.doc_id] = m
                net.store.set_status(inv.doc_id, {"pay": "matched", "hold": "on_hold", "awaiting_receipt": "awaiting_receipt"}[m["decision"]])
                res.append(m)
                if prev == "hold" and m["decision"] == "pay":
                    for c in net.work.list("active", type="invoice_hold"):
                        if c.dedupe_key == f"invoice_hold:{inv.doc_id}":
                            net.work.transition(c.id, "resolved", actor(run), note="Re-matched: discrepancy cleared.", resolution="re-matched")
                            resolved.append(c.id)
                if args.open_cases and m["decision"] == "hold":
                    msg = "; ".join(f"{f['code']} ({f['item'] or '-'}): {f['evidence']}" for f in m["findings"] if f["severity"] == "error")
                    c, new = net.work.open(title=f"Invoice {inv.number} on hold ({inv.sender})", type="invoice_hold",
                                           priority="P2" if m["amount_at_risk"] > 1000 else "P3", partner=inv.sender, partner_visible=True,
                                           links=[inv.doc_id], dedupe_key=f"invoice_hold:{inv.doc_id}", actor=actor(run),
                                           data={"amount_at_risk": m["amount_at_risk"]})
                    if new:
                        net.work.comment(c.id, "system", f"Invoice {inv.number} is on hold: {msg}. Please confirm or send a corrected invoice.",
                                         visibility="partner")
                        cases.append(c.id)
            net.save_checks()
            hold = [m for m in res if m["decision"] == "hold"]
            meta = store.put_frame(pd.DataFrame([{"invoice": m["invoice"], "supplier": m["supplier"], "po": m["po"], "amount": m["amount"],
                                                  "decision": m["decision"], "amount_at_risk": m["amount_at_risk"],
                                                  "findings": ",".join(sorted({f["code"] for f in m["findings"]}))} for m in res]),
                                   "invoice_match", description="3-way match results", session_id=run.session_id) if res else None
            return ToolResult(summary={"matched": len(res), "pay": sum(m["decision"] == "pay" for m in res), "hold": len(hold),
                                       "awaiting_receipt": sum(m["decision"] == "awaiting_receipt" for m in res), "cases_resolved": resolved,
                                       "value_on_hold": round(sum(m["amount"] for m in hold), 2),
                                       "amount_at_risk": round(sum(m["amount_at_risk"] for m in hold), 2),
                                       "findings": dict(Counter(f["code"] for m in res for f in m["findings"])),
                                       "holds": [{k: m[k] for k in ("invoice", "doc_id", "supplier", "po", "amount", "amount_at_risk")} |
                                                 {"why": [f["code"] for f in m["findings"] if f["severity"] == "error"]} for m in hold][:20],
                                       "match_handle": meta.id if meta else None, "cases_opened": cases, "checks": MATCH_CHECKS},
                              artifacts=[meta.id] if meta else [])

        class ReleaseArgs(BaseModel):
            doc_ids: list[str]
            override_reason: str | None = Field(default=None, description="Required to release an invoice that is on hold")

        @tool("release_invoices", risk=Risk.WRITE, tags=("decision",), facts=facts)
        def release_invoices(args: ReleaseArgs, run: ToolRunContext) -> ToolResult:
            """Approve invoices for payment. Matched invoices release directly; held ones need an override reason."""
            done, refused = [], []
            for i in args.doc_ids:
                m = net.matches.get(i)
                if m is None:
                    refused.append({"doc_id": i, "reason": "not matched yet; run match_invoices"})
                    continue
                if m["decision"] != "pay" and not args.override_reason:
                    refused.append({"doc_id": i, "reason": f"{m['decision'].replace('_', ' ')}; give override_reason"})
                    continue
                net.store.set_status(i, "approved_for_payment", released_by=actor(run), override_reason=args.override_reason)
                done.append({"doc_id": i, "invoice": m["invoice"], "amount": m["amount"]})
            return ToolResult(summary={"released": done, "refused": refused, "released_value": round(sum(x["amount"] for x in done), 2)},
                              is_error=bool(refused) and not done)

        # ---- supplier performance → planning ----------------------------------------------------------------
        class ScoreArgs(BaseModel):
            master_handle: str | None = Field(default=None, description="Item master to update with measured lead times")
            min_observations: int = 3

        @tool("partner_scorecards", risk=Risk.COMPUTE)
        def partner_scorecards_t(args: ScoreArgs, run: ToolRunContext) -> ToolResult:
            """Supplier scorecards from the document trail (ack rate/latency, OTIF, ship-notice accuracy, invoice
            first-pass match, measured lead time). With master_handle, writes a new item master whose lead time
            mean/std are the *measured* values, for compute_inventory_policy."""
            sc = partner_scorecards(net.store, net.registry, list(net.matches.values()))
            meta = store.put_frame(sc, "scorecard", description="partner scorecards", session_id=run.session_id)
            lt = lead_time_overrides(net.store, net.registry, args.min_observations)
            out: dict[str, Any] = {"scorecard_handle": meta.id, "scorecards": records(sc, 20), "metrics": METRIC_DESCRIPTIONS,
                                   "measured_lead_times": records(lt, 30)}
            arts = [meta.id]
            if args.master_handle and len(lt):
                m = store.get_frame(args.master_handle).copy()
                key = "item" if "item" in m.columns else next((c for c in m.columns if m[c].astype(str).isin(lt["item"]).any()), None)
                if key:
                    m = m.merge(lt.rename(columns={"item": key}), on=key, how="left", suffixes=("_contract", ""))
                    for c in ("lead_time_weeks", "lead_time_std_weeks"):
                        if f"{c}_contract" in m.columns:
                            m[c] = m[c].fillna(m[f"{c}_contract"])
                    m["lead_time_source"] = m["observations"].notna().map({True: "measured", False: "contract"})
                    mm = store.put_frame(m, "table", parents=[args.master_handle], description="item master with measured lead times",
                                         params={"source": "partner_scorecards"}, session_id=run.session_id)
                    out["master_handle"] = mm.id
                    out["items_updated"] = int(m["observations"].notna().sum())
                    arts.append(mm.id)
            return ToolResult(summary=out, artifacts=arts)

        # ---- order-to-cash -------------------------------------------------------------------------------------
        class PromiseArgs(BaseModel):
            policy_handle: str = Field(description="Inventory policy (current on-hand per item-location)")
            doc_ids: list[str] | None = Field(default=None, description="Customer orders (default: all not yet promised)")
            rule: Literal["priority", "fifo", "fair_share"] = "priority"
            start: date | None = None
            buckets: int = 12
            create_acks: bool = True

        @tool("promise_orders", risk=Risk.COMPUTE)
        def promise_orders_t(args: PromiseArgs, run: ToolRunContext) -> ToolResult:
            """Order promising: build time-phased available-to-promise per item from on-hand + open POs − earlier
            commitments, then confirm each customer order line (full / partial / later / backorder) by priority,
            FIFO or fair share; draft acknowledgements (855) to send back."""
            pol = store.get_frame(args.policy_handle)
            start = args.start or date.today()
            on_hand: dict[str, float] = defaultdict(float)
            for r in pol.itertuples(index=False):
                on_hand[str(r.unique_id).split("/")[-1]] += float(r.on_hand or 0.0)
            sup = open_supply(net.store)
            rc = pd.DataFrame({"item": sup["item"], "date": sup["expected"], "qty": sup["qty"]}) if len(sup) else None
            orders = [net.store.get(i) for i in args.doc_ids] if args.doc_ids else \
                [d for d in net.store.find(DocType.CUSTOMER_ORDER) if d.status == "received"]
            atp = atp_table(dict(on_hand), rc, net.promised, start=start, buckets=args.buckets)
            prom, atp2 = promise_orders(orders, atp, start=start, rule=args.rule, priority=config.customer_priority)
            if len(prom):
                add = prom[prom["promised_qty"] > 0][["item", "promised_date", "promised_qty"]].rename(columns={"promised_date": "date", "promised_qty": "qty"})
                add2 = prom[prom["remaining_qty"] > 0][["item", "remaining_date", "remaining_qty"]].rename(columns={"remaining_date": "date", "remaining_qty": "qty"})
                net.promised = pd.concat([net.promised, add, add2], ignore_index=True)
                net.save_promised()
                for o in orders:
                    net.store.set_status(o.doc_id, "promised")
            ack_ids = []
            if args.create_acks and len(prom):
                for a in acknowledgements(orders, prom, net.buyer_id, issue_date=start):
                    a.status = "draft"
                    net.store.add(a)
                    ack_ids.append(a.doc_id)
            pm = store.put_frame(prom, "promises", parents=[args.policy_handle], description="order promises", session_id=run.session_id) if len(prom) else None
            am = store.put_frame(atp2, "atp", parents=[args.policy_handle], description="available-to-promise", session_id=run.session_id)
            return ToolResult(summary={"orders": len(orders), **summarize_promises(prom), "promises_handle": pm.id if pm else None,
                                       "atp_handle": am.id, "draft_acks": ack_ids, "status_meaning": PROMISE_STATUS,
                                       "promises": records(prom.drop(columns=["received"], errors="ignore"), 20) if len(prom) else []},
                              artifacts=[x for x in (pm.id if pm else None, am.id) if x])

        # ---- disruption --------------------------------------------------------------------------------------
        class DisruptArgs(BaseModel):
            disruption: Disruption
            forecast_handle: str
            policy_handle: str = Field(description="Inventory policy: on-hand, safety stock, unit cost per item-location")
            master_handle: str | None = Field(default=None, description="Item master with a price column for revenue at risk")
            start: date | None = Field(default=None, description="Projection start (default: first forecast period)")
            open_case: bool = True

        @tool("assess_disruption", risk=Risk.COMPUTE, timeout_s=900)
        def assess_disruption(args: DisruptArgs, run: ToolRunContext) -> ToolResult:
            """Supply disruption response: project inventory week by week with and without the disruption, find which
            item-locations run short and when, the revenue at risk, and a costed mitigation plan (rebalance stock,
            alternate supplier, expedite, allocate)."""
            fc = bottom_forecast(store, args.forecast_handle)
            pol = store.get_frame(args.policy_handle)
            on_hand = {str(r.unique_id): float(r.on_hand or 0.0) for r in pol.itertuples(index=False)}
            ss = {str(r.unique_id): float(r.safety_stock or 0.0) for r in pol.itertuples(index=False)}
            price: dict[str, float] = {}
            if args.master_handle:
                m = store.get_frame(args.master_handle)
                key = "item" if "item" in m.columns else m.columns[0]
                pcol = next((c for c in ("price", "avg_price", "base_price", "unit_price", "sell_price") if c in m.columns), None)
                if pcol:
                    price = dict(zip(m[key].astype(str), m[pcol].astype(float)))
            if not price:
                for r in pol.itertuples(index=False):
                    price[str(r.unique_id).split("/")[-1]] = float(r.unit_cost or 0.0) * 1.3 or config.mitigation.default_price
            start = args.start or pd.to_datetime(fc["ds"]).min().date()
            res = assess(args.disruption, fc, on_hand, net.store, net.registry, start=start, price=price, safety_stock=ss, cfg=config.mitigation)
            parents = [args.forecast_handle, args.policy_handle]
            im = store.put_frame(res["impact"], "disruption_impact", parents=parents, description="disruption impact by item-location",
                                 params=args.disruption.model_dump(mode="json"), session_id=run.session_id)
            pm = store.put_frame(res["plan"] if len(res["plan"]) else pd.DataFrame(columns=["unique_id", "action"]), "mitigation_plan",
                                 parents=[im.id], description="mitigation plan", session_id=run.session_id)
            proj = pd.concat([res["baseline"].assign(scenario="baseline"), res["disrupted"].assign(scenario="disrupted")])
            prm = store.put_frame(proj, "projection", parents=parents, description="weekly projection baseline vs disrupted", session_id=run.session_id)
            s = res["summary"]
            case_id = None
            if args.open_case and s["series_impacted"]:
                c, _ = net.work.open(title=f"Disruption: {args.disruption.type} {args.disruption.partner or ''}".strip(), type="disruption",
                                     priority="P1" if s["revenue_at_risk"] > 50000 else "P2", partner=args.disruption.partner,
                                     links=[im.id, pm.id], dedupe_key=f"disruption:{json.dumps(args.disruption.model_dump(mode='json'), sort_keys=True)}",
                                     actor=actor(run), data=s, description=args.disruption.description or s["meaning"])
                case_id = c.id
            return ToolResult(summary={**s, "impact_handle": im.id, "plan_handle": pm.id, "projection_handle": prm.id, "case_id": case_id,
                                       "top_impacted": records(res["impacted"][["unique_id", "extra_short", "first_stockout_base", "first_stockout", "revenue_at_risk"]], 10),
                                       "plan": records(res["plan"], 15) if len(res["plan"]) else [], "mitigations": MITIGATIONS,
                                       "disruption_types": DISRUPTION_TYPES},
                              artifacts=[im.id, pm.id, prm.id])

        # ---- serialization --------------------------------------------------------------------------------------
        class SerialArgs(BaseModel):
            recalled_lots: list[str] = Field(default_factory=list)
            recalled_serials: list[str] = Field(default_factory=list)
            grace_days: int = 5
            open_cases: bool = True

        @tool("verify_serialization", risk=Risk.COMPUTE, timeout_s=900)
        def verify_serialization(args: SerialArgs, run: ToolRunContext) -> ToolResult:
            """Verify serialized product traceability from EPCIS events: every unit we shipped/received must have
            been commissioned once, shipped to us, received, not decommissioned, not expired or recalled, and match
            the ship notice. Suspect units are listed for quarantine and investigation cases are opened."""
            res = verify(net.store.events(), our_glns=net.our_glns(), recalled_lots=set(args.recalled_lots),
                         recalled_serials=set(args.recalled_serials), store=net.store, grace_days=args.grace_days)
            iss = res["issues"]
            meta = store.put_frame(iss if len(iss) else pd.DataFrame(columns=["kind"]), "serial_issues", description="serialization discrepancies",
                                   session_id=run.session_id)
            cases = []
            if args.open_cases and len(iss):
                for (kind, gtin), g in iss.groupby(["kind", iss["gtin"].fillna("-")]):
                    sev = g["severity"].iloc[0]
                    ctype = "suspect_product" if kind in ("not_commissioned", "duplicate_commissioning", "decommissioned_in_supply", "invalid_identifier", "recalled") else "shortage"
                    c, new = net.work.open(title=f"{kind.replace('_', ' ')}: {len(g)} unit(s) GTIN {gtin}", type=ctype,
                                           priority="P1" if sev == "critical" else "P2" if sev == "high" else "P3",
                                           links=[meta.id], dedupe_key=f"serial:{kind}:{gtin}", actor=actor(run),
                                           description=f"{SERIAL_CHECKS[kind][1]} Recommended: {SERIAL_CHECKS[kind][2]}",
                                           data={"epcs": [e for e in g["epc"].dropna().tolist()[:100]]})
                    if new:
                        cases.append(c.id)
            return ToolResult(summary={**res["summary"], "issues_handle": meta.id, "cases_opened": cases,
                                       "checks": {k: v[1] for k, v in SERIAL_CHECKS.items()},
                                       "examples": records(iss.drop(columns=["meaning", "recommended_action"], errors="ignore"), 10) if len(iss) else []},
                              artifacts=[meta.id])

        # ---- cases -------------------------------------------------------------------------------------------------
        class OpenCaseArgs(BaseModel):
            title: str
            type: str = "general"
            priority: Literal["P1", "P2", "P3", "P4"] = "P3"
            description: str = ""
            assignee: str | None = Field(default=None, description="'user:<name>' or 'agent:<agent or profile>'")
            partner: str | None = None
            partner_visible: bool = False
            links: list[str] = Field(default_factory=list)

        @tool("open_case", risk=Risk.COMPUTE, tags=("queue",))
        def open_case(args: OpenCaseArgs, run: ToolRunContext) -> ToolResult:
            """Open a work case with an SLA (P1 4h, P2 24h, P3 72h, P4 1 week), optionally shared with a partner."""
            c, new = net.work.open(actor=actor(run), **args.model_dump())
            return ToolResult(summary={"case": net.work.brief(c), "new": new, "case_types": CASE_TYPES})

        class UpdateCaseArgs(BaseModel):
            case_id: str
            status: Literal["open", "in_progress", "waiting_partner", "resolved", "closed", "cancelled"] | None = None
            assignee: str | None = None
            comment: str | None = None
            visibility: Literal["internal", "partner"] = "internal"
            resolution: str | None = None
            as_partner: str | None = Field(default=None, description="Post the comment as this partner (partner portal / API)")

        @tool("update_case", risk=Risk.COMPUTE, tags=("queue",))
        def update_case(args: UpdateCaseArgs, run: ToolRunContext) -> ToolResult:
            """Assign, comment on (internally or with the partner), or move a case through its workflow."""
            who = f"partner:{args.as_partner}" if args.as_partner else actor(run)
            if args.assignee:
                net.work.assign(args.case_id, args.assignee, who)
            if args.comment:
                net.work.comment(args.case_id, who, args.comment, "partner" if args.as_partner else args.visibility)
            if args.status:
                net.work.transition(args.case_id, args.status, who, resolution=args.resolution)
            return ToolResult(summary={"case": net.work.brief(net.work.get(args.case_id))})

        class ListCaseArgs(BaseModel):
            status: str | None = "active"
            type: str | None = None
            assignee: str | None = None
            partner: str | None = None
            partner_view: bool = Field(default=False, description="Show what the partner sees (shared cases and messages only)")

        @tool("list_cases", risk=Risk.READ, concurrency_safe=True)
        def list_cases(args: ListCaseArgs, run: ToolRunContext) -> ToolResult:
            """List work cases with SLA status (on_track / at_risk / breached), or a partner's view of shared cases."""
            if args.partner_view and args.partner:
                return ToolResult(summary={"partner": args.partner, "cases": net.work.partner_view(args.partner)})
            cs = net.work.list(args.status, args.type, args.assignee, args.partner)
            return ToolResult(summary={"stats": net.work.stats(), "cases": [net.work.brief(c) for c in cs[:50]]})

        # ---- control tower ------------------------------------------------------------------------------------------
        class TowerArgs(BaseModel):
            as_of: date | None = Field(default=None, description="Evaluation date (default: today, or the latest document date if older)")

        @tool("control_tower", risk=Risk.READ, concurrency_safe=True)
        def control_tower(args: TowerArgs, run: ToolRunContext) -> ToolResult:
            """One view across plan and execution: open supply and holds, supplier reliability, case SLAs, planning
            exceptions, serialization status and how agents are performing."""
            sup = open_supply(net.store)
            held = [m for m in net.matches.values() if m["decision"] == "hold"]
            latest = max((d.issue_date for d in net.store.find() if d.issue_date and d.source_format not in ("planned", "generated")),
                         default=date.today())
            as_of = args.as_of or min(date.today(), latest)
            late_open = sup[pd.to_datetime(sup["expected"]) < pd.Timestamp(as_of)] if len(sup) else sup
            acks_needed = []
            acked = {d.ref_po for d in net.store.find(DocType.PO_ACK)}
            for d in net.store.find(DocType.PURCHASE_ORDER):
                if d.status in ("sent",) and d.number not in acked and d.issue_date and (as_of - d.issue_date).days > 2:
                    acks_needed.append(d.number)
            sc = partner_scorecards(net.store, net.registry, list(net.matches.values()))
            out: dict[str, Any] = {
                "as_of": str(as_of),
                "execution": {"open_po_lines": int(len(sup)), "in_transit_lines": int(sup["in_transit"].sum()) if len(sup) else 0,
                              "past_due_po_lines": int(len(late_open)), "pos_awaiting_ack_list": acks_needed[:10],
                              "open_po_value": round(float((sup["qty"] * sup["unit_price"].fillna(0)).sum()), 2) if len(sup) else 0.0,
                              "pos_awaiting_ack": len(acks_needed), "invoices_on_hold": len(held),
                              "amount_at_risk_on_holds": round(sum(m["amount_at_risk"] for m in held), 2),
                              "customer_orders_unpromised": len([d for d in net.store.find(DocType.CUSTOMER_ORDER) if d.status == "received"])},
                "suppliers": records(sc[["partner", "name", "otif", "ack_rate", "lead_time_vs_contract", "score", "tier"]], 20) if len(sc) and "otif" in sc else [],
                "cases": net.work.stats(),
            }
            if ctx.has("exceptions"):
                out["planning_exceptions"] = ctx.exceptions.stats()
            if ctx.has("governance"):
                out["agents"] = ctx.governance.agent_kpis()
            if ctx.has("llm"):
                out["model_usage"] = dict(ctx.llm.resolutions)
            return ToolResult(summary=out)

        for t in (network_overview, register_partner, list_partners, ingest_documents, list_documents, draft_purchase_orders_t,
                  validate_purchase_orders, approve_purchase_orders, send_documents, match_invoices, release_invoices,
                  partner_scorecards_t, promise_orders_t, assess_disruption, verify_serialization, open_case, update_case,
                  list_cases, control_tower):
            ctx.track(ctx.tools.register(t))
