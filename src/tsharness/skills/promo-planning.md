---
name: promo-planning
description: Evaluate a promotion or price change before committing stock.
---
# Promo / price planning
1. `estimate_price_elasticity` — if history cannot identify it, say so and state the prior used.
2. `run_scenario` with levers: price_change and/or promo (filtered to the regions/items and dates of the event).
3. Compare demand, revenue, safety stock and order value vs baseline; flag stores that would stock out.
4. Recommend the pre-build quantity and the review checkpoint after the event.
