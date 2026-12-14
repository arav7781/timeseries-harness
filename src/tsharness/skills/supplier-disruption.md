---
name: supplier-disruption
description: A supplier, plant or lane is disrupted — quantify impact and agree a mitigation plan.
---
1. Confirm the facts: which partner / items / locations, delay or outage window (ask if unknown).
2. Make sure a current forecast and inventory policy exist (run_playbook weekly_forecast if not).
3. assess_disruption with the disruption, forecast_handle and policy_handle (master_handle for prices).
4. Explain: items short and when (first_stockout vs baseline), extra shortage units, revenue at risk.
5. Walk through the mitigation plan (rebalance → alternate supplier → expedite → allocate) with costs.
6. search_knowledge "disruption response" for escalation rules; update the disruption case with the recommendation
   and assign it to the supply planner. New POs go through draft/validate/approve as usual.
