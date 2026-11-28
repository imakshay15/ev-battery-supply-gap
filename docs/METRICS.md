# Metrics and checks

## Formulas

| ID | Name | Formula |
|---|---|---|
| SG-1 | Supply gap | `usable = on_hand - reserved`; `arriving = units of shipments with eta_days + expected_delay_days <= horizon_days`; `gap = max(0, demand + safety_stock - usable - arriving)`. With `include_safety_stock = false` the safety stock term is dropped. |
| | Coverage days | `usable / (demand / horizon_days)` |
| | Reorder-window test | coverage days < `supplier_lead_time_days + expected_delay_days` |
| HHI-1 | Import concentration | `HHI = sum(share^2) * 10,000`, share = origin country's part of import value in the year. 10,000 means one country. |
| RS-1 | Risk score (heuristic) | Weighted mean of: gap ratio (gap / demand, capped at 1), reorder-window breach (0 or 1), top import share, disruption score. Missing inputs are left out and the weights are re-scaled. Default weights 0.40 / 0.20 / 0.25 / 0.15 are **design choices**, set in `config/policy.toml`. |
| DS-1 | Disruption score (heuristic) | `min(1, weighted event count / scale)`; weights High 1.0, Medium 0.5, Low 0.2; scale 3. |
| SV-1 | Event severity (heuristic) | High if the text names a halt, closure or shutdown, or lasts 3 days or more; Medium for 2 days; otherwise Low. |
| FC-1 | Import value forecast | Best of seasonal naive, seasonal drift, damped Holt-Winters by mean WAPE in a rolling-origin backtest (6-month horizon, 3-month step, at least 36 months of training). |

WAPE = sum of absolute errors / sum of actual values. Lower is better.

**Worked example** (plan numbers: demand 20,000, on hand 8,000, in transit 5,000 arriving in 10 days, safety stock 6,000, 30 days):
gap with safety stock = 20,000 + 6,000 − 8,000 − 5,000 = **13,000**. Without safety stock = **7,000**. Coverage = 8,000 / (20,000 / 30) = 12 days.

## Validation checks

| ID | Check | Severity |
|---|---|---|
| V00 | Raw files match `MANIFEST.sha256` | ERROR |
| V01 | Each maker row: sum of state cells = printed total | ERROR |
| V02 | Each year: sum of totals = sum of cells | ERROR |
| V03 | No rows in quarantine | ERROR |
| V04 | Unique keys | ERROR |
| V05 | Category table rows, columns and grand total agree | ERROR |
| V06 | Maker-file grand total = category-table grand total | ERROR |
| V07 | Per-state totals agree between the two VAHAN sources | ERROR |
| V08 | TradeStat: one commodity, unique country-month, no nulls | ERROR |
| V09 | Rs and US$ columns use one exchange rate per month (within 0.5%, rows of US$ 5 M or more) | ERROR |
| V10 | Every country has every month | WARN |
| V11 | Data reaches the end month named in the report header | WARN |
| V12 | Maker names that look like the same company | INFO |

The two known warnings: Australia has no row for April 2025, and the report header promises data to November 2026 while the files end in September 2026.
