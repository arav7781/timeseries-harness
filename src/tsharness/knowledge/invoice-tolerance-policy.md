---
title: Invoice matching and payment policy (template)
kind: policy
tags: [accounts payable, 3-way match, p2p]
---
# Three-way match
An invoice is paid only when it matches the purchase order (item and price), the ship notice and the goods receipt (quantity).
Price tolerance and quantity tolerance come from the supplier record (default 2%).

# Awaiting receipt
Invoices that arrive before the goods receipt wait in "awaiting receipt" and are re-matched automatically when the receipt is posted. They are not a supplier error.

# Holds
Price above PO price beyond tolerance, invoiced quantity above received quantity, items not on the PO and duplicate invoices put the invoice on hold.
The hold case is shared with the supplier, who can confirm or send a corrected invoice in the same thread.
Releasing a held invoice requires a written override reason and, above 10,000, a manager.

# Duplicate invoices
An invoice with the same number, or the same PO and amount as an earlier invoice from the same supplier, is treated as a duplicate until proven otherwise.
