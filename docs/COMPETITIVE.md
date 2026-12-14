# TimeSeries Harness vs TraceLink OPUS

This compares the TimeSeries Harness with TraceLink's OPUS platform. It covers where the harness matches OPUS, where it goes further, and where it does not compete.

**How the comparison was made.** TraceLink's capabilities come from its own public announcements and web pages, listed under Sources. These are vendor marketing; we have not used OPUS. Harness capabilities are stated only where code exists in this repository and a test exercises it.

## Summary

TraceLink OPUS is a **multi-enterprise execution network**. Its core is:

- the "Integrate-Once" business network, which TraceLink says connects 300,000+ authenticated partners;
- agents that run order-to-cash, procure-to-pay, contract-manufacturer coordination and disruption response on that network;
- deep pharmaceutical compliance (DSCSA serialization and exception management).

The TimeSeries Harness began as a **planning harness**: forecasting, reconciliation, inventory optimization and scenarios. It now also has an **execution layer** that parses the same B2B documents and runs the same lighthouse processes. Its added value is that plan and execution run in one governed system:

- Purchase orders are drafted from the inventory policy, then checked against the forecast before anyone approves them.
- Supplier lead times measured from the document trail feed back into safety stock.
- Disruptions are assessed on the same time-phased projection the plan uses.
- Every agent action passes through guardrails that are enforced in code, and lands in a hash-chained audit trail.

**What the harness cannot match today:** TraceLink's partner network effect and its regulated-industry track record (validation, certifications, operations). Both come from years of operation and customers, not from code. The "Honest gaps" section covers them.

## Capability matrix

Key:
- **Yes**: built and covered by tests in this repository.
- **Claimed**: stated in TraceLink's public material.
- **Partial**: works with limits; the limits are noted in the row.

| Capability | TraceLink OPUS (public material) | TimeSeries Harness | Notes |
|---|---|---|---|
| **Planning** | | | |
| Statistical / ML demand forecasting with backtests and ensembles | Not a stated focus | **Yes**: statsforecast, mlforecast, rolling-origin backtest, honest ensemble, conformal intervals | On the M5 Walmart subset, the ensemble beats SeasonalNaive by 33% MASE |
| Hierarchical reconciliation (bottom-up, top-down, middle-out, MinT-shrink) | Not stated | **Yes**: 9 methods with coherence checks | |
| Inventory optimization (safety stock, ROP, order-up-to, EOQ, MOQ/pack) plus Monte Carlo validation | Not stated | **Yes**: simulated service level lands within about 1pp of target | |
| What-if scenarios, price elasticity, promotions, cold start | Not stated | **Yes** | Elasticity falls back to a stated prior when the data cannot identify it |
| Production data-quality checks and fixes (gaps, duplicates, unit of measure, supersession, stockouts, partial periods...) | Not stated | **Yes**: about 25 checks, safe auto-fix, lineage | |
| Medallion lakehouse (bronze, silver, gold) on Delta Lake or Databricks, plus cloud warehouse connectors | "OPUS Metrics & Lakehouse" observability is claimed | **Yes**: Delta and Parquet, Databricks Unity Catalog, Snowflake, BigQuery, Athena, SQL | |
| **Network and documents** | | | |
| B2B documents: X12 850/855/856/810/846 and EDIFACT ORDERS/ORDRSP/DESADV/INVOIC | Claimed ("integrate once"; network transactions) | **Yes**: parsers and writers, round-trip tested, custom delimiters and escapes | **Partial**: no AS2/SFTP/VAN transport (outbox folder only) |
| GS1 identifiers (GTIN, GLN, SSCC check digits; SGTIN and SSCC URNs; Digital Link) | Claimed | **Yes** | |
| EPCIS 2.0 events (commissioning, aggregation, shipping, receiving) | Claimed (serialization and DSCSA) | **Yes**: JSON-LD parse and write | **Partial**: in-process store, not a scaled EPCIS repository |
| Partner registry with contracts | Claimed (300k+ partners on the network) | **Yes**: identifiers, channels, terms, capacity | Our registry holds the partners *you* add; it has no network of its own |
| **Agentic business processes** | | | |
| Procure-to-pay: PO validation | Claimed (agents approve or decline POs) | **Yes**: contract, MOQ/pack, price, lead time, capacity, duplicates, budget, approval limit, **checked against the forecast and inventory plan** | Plan-aware validation is our differentiator |
| Procure-to-pay: 3-way match | Claimed (validate invoices) | **Yes**: PO, ASN, receipt and invoice; duplicate detection; "awaiting receipt" with automatic re-match; holds shared with the supplier | In tests, holds exactly matched the injected price, quantity and duplicate errors |
| Order-to-cash order promising | Claimed | **Yes**: cumulative ATP with look-ahead; priority, FIFO or fair-share allocation; drafts the 855 acknowledgement | |
| Supply disruption response | Claimed | **Yes**: time-phased projection with and without the disruption; revenue at risk; costed plan (rebalance, alternate supplier, expedite, allocate) | |
| Contract manufacturer coordination | Claimed | **Partial**: CMO role, inventory advice (846), serialized CMO flows, cases | No dedicated CMO batch-release workflow |
| **Compliance** | | | |
| DSCSA serialization checks and suspect-product workflow | Claimed (mature, regulated customer base) | **Yes, technical checks only**: not commissioned, cloned, diverted, shipped-not-received, decommissioned re-entry, recalled, expired, ASN/EPCIS mismatch, missing transaction information. Suspect-product cases follow an SOP | **Not** a validated compliance product; no FDA or state reporting integration |
| **Collaboration and agents** | | | |
| Multi-enterprise exception collaboration (POET-like) | Claimed | **Yes**: cases with SLAs, partner-visible threads, a partner view, comments posted as the partner | No hosted partner portal yet; the REST API is the integration point |
| No-code agent profiles (intent, objectives, tasks, decisions, rules) | Claimed ("IOTDR") | **Yes**: YAML or JSON profiles become the agent's prompt | |
| Rules enforced as guardrails | Claimed (rules, approval gates) | **Yes, enforced in code**: rules that compile become deterministic guardrails; the rest are reported as *prompt-only, not enforced* | Transparency about which rules are actually controls |
| Progressive autonomy with trust metrics | Claimed | **Yes**: supervised, assisted or autonomous; approval deciders; per-agent trust ledger with promote and demote recommendations | |
| Reasoning artifacts (policies, SOPs, decision criteria) | Claimed ("OPUS Brain") | **Yes**: knowledge base with TF-IDF search and optional embeddings; agents cite [title › section] | |
| Event-to-action automation | Claimed (object events and action scripts) | **Yes**: safe condition language, templating, loop protection; actions run through approvals and guardrails | |
| Multi-model routing | Claimed | **Yes**: task class to model chain with credential-aware fallback (Claude, OpenAI, Azure, Gemini, Vertex, OpenRouter, Groq, Ollama or any OpenAI-compatible API, chosen in the UI) | |
| Audit trail | Claimed (GxP-aligned audit trails) | **Yes**: SHA-256 hash chain; tamper and deletion detection tested; signature meaning on human approvals | Supports Part 11-style expectations; **not validated** |
| Control tower and agent observability | Claimed | **Yes**: execution KPIs, supplier tiers, case SLAs, planning exceptions, agent trust, model usage | |
| **Platform** | | | |
| Numbers verified against tool results | Not stated | **Yes**: every number in an agent's answer must trace to a logged tool result | |
| Deterministic playbooks with no LLM in the loop | Not stated | **Yes**: weekly_forecast and medallion_refresh | |
| Interfaces | Web SaaS | CLI, REST API, Web UI, MCP server (the last three are in progress) | |
| Deployment and licensing | Proprietary multi-tenant SaaS | Open source, runs locally or in your cloud, model-agnostic, plugin architecture | |

## Where the harness is ahead

1. **Plan and execution in one loop.** The same artifacts flow from forecast to policy, to POs, to matching, to scorecards, and back into policy:
   - POs that the demand plan does not support are flagged before they are sent.
   - Open POs are netted out of new orders.
   - Lead time measured from the document trail replaces the contract lead time in safety-stock calculations.
2. **Controls you can audit.** A natural-language rule is either compiled into a guardrail that the tool pipeline enforces, or explicitly reported as prompt-only.
   - The model cannot argue past an enforced guardrail.
   - Escalations are flagged `requires_human` and are never auto-approved, even in headless pipelines.
3. **Numbers you can trust.** Every agent answer passes through a numeric verifier that traces each figure to a logged tool result.
4. **Open and model-agnostic.**
   - Any OpenAI-compatible model works; the router picks one per task class.
   - Every capability is a plugin, so a company can add its own ERP, WMS or partner connector without forking.
5. **Analytics depth that TraceLink does not offer publicly:** forecasting, reconciliation, inventory optimization, scenario analysis and a data-quality engine for production data.

## Honest gaps (what we cannot simply build)

1. **The network effect.** TraceLink's main claim is that a company integrates once and immediately trades with partners who are already on the network (300,000+ per TraceLink).
   - The harness speaks the same document standards, but every partner must still be connected one by one.
   - No amount of code recreates an installed partner base.
   - The realistic route is interoperability: speak the standards, and connect to existing networks and VANs rather than replace them.
2. **Regulatory standing.** Pharmaceutical customers buy DSCSA and EU FMD solutions with validation packages, an audit history and certifications. Those come from a quality system and years of regulated operation, not from software features.
   - Our serialization checks are technically sound and tested.
   - They have **not** been validated (IQ/OQ/PQ) or certified, and the harness does not file FDA or state reports.
3. **Operational B2B transport.** We parse and generate the documents, but do not yet run AS2, SFTP or VAN transport, MDN acknowledgements, partner onboarding services or 24×7 network operations.
4. **Scale and maturity.** OPUS runs in production for large enterprises. The harness has been exercised on synthetic networks and the M5 dataset only.

## How we would close the gaps

1. **Transport adapters.** Add AS2 (MDN, certificates), SFTP and VAN mailboxes as connector plugins, and keep the outbox as the internal contract.
2. **Interoperability before replacement.** Connect to existing networks and EPCIS repositories through their APIs, so a company keeps its current network and adds our planning and governance on top.
3. **A validation kit for regulated customers.** Provide requirements traceability, IQ/OQ/PQ templates generated from the test suite, a change-control log built on the audit chain, and an SBOM.
4. **Partner portal.** Put the partner case view behind authentication, so suppliers can answer holds and discrepancies themselves.

## Evidence

These results come from this repository's tests: `tests/integration/test_network.py`, `tests/unit/test_network_formats.py`, the planning tests and the M5 run.

- **Document formats:** X12 and EDIFACT round-trips are lossless for POs, acknowledgements, ship notices and invoices, including custom delimiters and EDIFACT escaping.
- **Automation:** rules 3-way matched every invoice on arrival and re-matched on goods receipt. The holds equalled the injected price mismatches, over-invoicing and duplicates, and no invoice was left awaiting receipt.
- **Serialization:** every injected defect was found (never commissioned, cloned serial, shipped-not-received, received-not-shipped, recalled lot), along with the resulting ASN/EPCIS count mismatch.
- **Agent governance:** a profiled agent with assisted autonomy:
  - approved a clean PO on its own;
  - had a PO above $25k escalated to a person, who rejected it;
  - needed approval to send to a partner;
  - was blocked from a tool outside its profile.

  Trust metrics and audit records reflected each of these events.
- **Audit integrity:** the audit chain detects both a modified record and a deleted record.
- **Planning:** on M5, the ensemble's holdout MASE was 0.548, a 33% improvement on SeasonalNaive. MinT-shrink reconciliation removed every coherence gap, and simulated service levels landed within about 1pp of target.

## Sources (TraceLink public material; vendor marketing, unverified by us)

- TraceLink OPUS AI platform release: https://www.tracelink.com/about/news-room/tracelink-unveils-breakthrough-release-opus-ai-platform
- TraceLink agents: https://www.tracelink.com/agents
- DSCSA exception management: https://www.tracelink.com/resources/tracelink-university/dscsa-exception-management
- Supply chain work management and compliance exceptions: https://www.tracelink.com/about/news-room/tracelink-introduces-supply-chain-work-management-compliance-exception
- Press releases (AAP / Cision):
  - https://www.aap.com.au/aapreleases/cision20260723ae08442/
  - https://www.aap.com.au/aapreleases/cision20260806ae20084/
  - https://www.aap.com.au/aapreleases/cision20260413ae31923/
  - https://www.aap.com.au/aapreleases/cision20260827ae34412/
  - https://www.aap.com.au/aapreleases/cision20251006ae90572
  - https://www.aap.com.au/aapreleases/cision20260609ae79514/
