---
title: Purchase order approval policy (template)
kind: policy
tags: [procurement, approval, p2p]
---
# Scope
Applies to replenishment purchase orders created from the inventory plan or by buyers. This is a template; adapt the limits to your delegation-of-authority matrix.

# Approval limits
POs up to 25,000 (PO currency) may be approved by a buyer or by an agent with assisted autonomy when every validation check passes.
POs above 25,000 need a supply-chain manager. POs above 250,000 need the head of procurement.

# Validation required before approval
Every PO line must have a contract term with the supplier (price, MOQ, case pack, lead time).
Unit price must be within the supplier's price tolerance of the contract price.
Quantity must respect MOQ and case pack.
The order must be supported by the demand plan: not more than 1.5x the policy's recommended order and not above 26 weeks of forecast cover after receipt.
The requested delivery date must respect the contracted lead time.

# Holds
A held PO gets a po_review case that states the failed check and the evidence. Buyers clear the hold by correcting the PO or by approving with a written override reason, which is kept in the audit trail.
