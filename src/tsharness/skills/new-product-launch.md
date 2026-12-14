---
name: new-product-launch
description: Forecast and stock a new item with no history using analog items.
---
# New product launch
1. Get the new item's attributes (category, brand, price, pack) and the launch locations.
2. `coldstart_forecast` with the item master; show the analogs and their similarity.
3. Discuss the interval width (launch uncertainty) and propose a conservative initial buy (q50 for the first
   lead time + safety stock from the q90 spread).
4. Recommend a review after 4 periods of actual sales, then switch to the normal backtested forecast.
