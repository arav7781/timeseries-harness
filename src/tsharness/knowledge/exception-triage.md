---
title: Planning exception triage guide
kind: decision_criteria
tags: [exceptions, forecast, inventory]
---
# Order of work
Stockout risk on high-value items first, then forecast bias alerts, then data problems that block planning, then overstock.

# Forecast bias
A bias alert needs the tracking signal beyond its limit and a consistent sign across backtest windows. Check promotions, price changes and supersessions before overriding the forecast.

# Demand anomalies
Zero sales while the forecast expects demand usually means a stockout or a data feed problem, not lost demand. Check the on-hand position before changing the forecast.
