---
name: data-incident
description: Triage a suspicious data load (sudden drop/spike, late or restated data) before it reaches planning.
---
# Data incident triage
1. `dq_check` with `previous_handle` (last good snapshot) and `as_of` — look for freshness, partial period,
   restatement, schema and distribution drift.
2. For lakehouse data: `lake_history` and `lake_diff` on silver to see exactly what changed and when; check the
   silver quarantine table.
3. Decide: fix (dq_fix), trim the partial period, or hold the run. Never publish gold from a dataset with open
   critical issues.
4. Raise a data_quality exception with the evidence handle and the owner of the source system.
