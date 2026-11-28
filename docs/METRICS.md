# Metrics, formulas and checks

Every formula has an id that appears in tool answers (`provenance.formula_id`) and in the code.
Thresholds and weights live in `config/policy.toml`; they are **design choices**, not measured values.

## Formulas

| ID | Name | Definition | Units | Code |
|---|---|---|---|---|
| SG-1 | Supply gap | `usable = on_hand − reserved`; `arriving = Σ units of shipments with eta_days + expected_delay_days ≤ horizon_days`; `gap = max(0, demand + safety_stock − usable − arriving)`. With `include_safety_stock=false` the safety-stock term is dropped | units | `metrics/supply_gap.py`, Spark: `analytics/supply_risk.py` |
| | Coverage (SG-1) | `usable / (demand / horizon_days)`; none when demand is 0 | days | same |
| | Reorder-window test | coverage < `supplier_lead_time_days + expected_delay_days` → "order now" | bool | same |
| IC-1 | Inventory coverage (actuals) | `usable / mean daily demand of the last 28 days` (actual history, not forecast) | days | `analytics/features.py` job 03 |
| ED-1 | Expected port delay | `ceil(latest vessel delay hours at the destination port / 24)`; 0 for domestic road supply. SG-1 applies the **largest** delay among a product's inbound shipments to all of them (conservative) | days | `metrics.expected_delay_days`, job 08 |
| HHI-1 | Import concentration | `Σ share² × 10,000`, share = origin country's part of import **value** among the 13 downloaded countries in the year | 0–10,000 | `metrics.hhi`, gold job |
| FC-1 | Import value forecast | Best of seasonal naive / seasonal drift / damped Holt-Winters by mean WAPE (rolling origin: 6-month horizon, 3-month step, ≥ 36 months training) | US$ million | `forecast/baseline.py` |
| FD-1 | Component unit forecast | Best of trailing_mean_28 / seasonal_naive_7 / weekday_mean_8w by mean WAPE (8 rolling origins, 14 days apart, 30-day horizon). Rejects series with missing days | units | `forecast/demand_units.py` |
| DS-1 | Disruption score (heuristic) | `min(1, Σ severity weight / scale)`; High 1.0, Medium 0.5, Low 0.2; scale 3; 30-day lookback | 0–1 | `news/classifier.py`, job 06 |
| SV-1 | Event severity (heuristic) | High if the text names a halt/closure/shutdown or ≥ 3 days; Medium for 2 days; else Low | label | `news/classifier.py` |
| WX-1 | Weather severity | High if flood/cyclone alert or rain ≥ 115.6 mm (IMD "very heavy"); Medium if rain ≥ 64.5 mm (IMD "heavy") or wind ≥ 62 km/h; else Low; unknown if neither rain nor wind is known | label | `metrics.weather_severity`, Spark `weather_severity_col` (tested equal) |
| PD-1 | Port delay score | `min(1, delay hours / 72)` | 0–1 | `metrics.port_delay_score` |
| RS-1 | Risk score, manual scenario (heuristic) | Weighted mean of gap ratio (0.40), reorder-window breach (0.20), top import share (0.25), DS-1 (0.15). Missing inputs are dropped and the weights re-scaled | 0–1 | `metrics.risk_score` |
| RS-2 | Product risk score (heuristic) | Weighted mean of gap ratio 0.30, reorder-window breach 0.15, import concentration 0.20, DS-1 0.10, PD-1 0.15, weather (Low 0 / Medium 0.5 / High 1) 0.10; same missing-input rule. **No score when the gap itself is unknown** (`gap_status = no_data`). Bands: High ≥ 0.60, Medium ≥ 0.35 | 0–1 | `metrics.product_risk_score`, job 08 |
| AS-1 | Alternative supplier filter | same product, not the current supplier, spare monthly capacity > 0, on-time rate ≥ 0.85, average lead time ≤ 30 days; different-country suppliers listed first | list | `mcp_server/tools.py` |
| PA-1 | Suggested actions | Rules: gap > 0 → cover shortfall; coverage < window → order now; late shipments → chase/split; port delay ≥ 24 h → alternative route; concentration ≥ 0.60 → second source; weather High → pre-position stock; no data → collect a snapshot. Suggestions for a human; nothing is executed | text | `analytics/supply_risk.py` |

`import_concentration` in RS-2 is the real TradeStat top-origin share for products whose HS code is under 8507
(BAT001, CEL001), otherwise the synthetic supplier-capacity share of the largest supplier country. The table says which
(`import_concentration_source`). **Neither RS-1 nor RS-2 nor DS-1 is a probability**; none is calibrated against outcomes.

WAPE = Σ|actual − forecast| / Σ|actual|. Lower is better.

## Worked examples (hand-checked; each is a test)

**Plan example, canonical SG-1** (plan PDF inputs: demand 20,000; on hand 8,000; in transit 5,000 arriving in 10 days;
safety stock 6,000; 30 days; reserved and delay assumed 0):
gap with safety stock = 20,000 + 6,000 − 8,000 − 5,000 = **13,000**; without = **7,000**; coverage = 8,000 / (20,000/30)
= **12 days**; reorder window 18 days → order now. (`tests/test_supply_gap.py`)

**Reconciliation with the plan PDF's "5,500 units".** The plan PDF shows an illustrative supply gap of 5,500 with the
inputs above. SG-1 cannot produce 5,500 from those inputs under any documented option: with safety stock 13,000,
without 7,000; even if the 5-day expected delay is applied, the shipment still arrives on day 15 ≤ 30 and the results
are unchanged. 5,500 would need, for example, 1,500 more usable units than stated. The repository's tested SG-1 is
therefore canonical, and 5,500 is treated as an illustrative figure from the plan, not a measured result. The number
guard rejects it in LLM text (`test_guard_accepts_tool_numbers_and_rejects_the_plan_pdf_figure`).

**Synthetic BMS001 @ Pune (low stock)**: FD-1 demand 18,361; usable 8,000 − 500 = 7,500; safety stock 6,000; shipment
5,000 with eta 10 days + ED-1 2 days (JNPT 39.8 h) = 12 ≤ 30 → arrives. Gap = 18,361 + 6,000 − 7,500 − 5,000 = **11,861**.
Coverage = 7,500 / (18,361/30) = **12.3 days** < reorder window 18.3 (observed lead time) + 2 = **20.3 days**.

**Synthetic CEL001 @ Chennai (port disruption)**: shipment 20,000 with eta 28 days + ED-1 4 days (Chennai 87.5 h) = 32 > 30
→ too late. Gap = 33,362 + 8,000 − 23,500 − 0 = **17,862**. Without the port delay it would be 0 (test
`test_port_delay_is_the_cause_of_the_cel001_gap`).

**RS-2 hand calculation**: parts gap 0.5, breach 1, concentration 0.8, disruption missing, port 0.5, weather 1 →
(0.3·0.5 + 0.15·1 + 0.2·0.8 + 0.15·0.5 + 0.1·1) / 0.9 = 0.635 / 0.9 = **0.706**.

Edge cases with tests: zero demand (no coverage figure), no shipment, reserved stock, shipment exactly on and after the
horizon, missing inventory (`no_data`, no risk score), partial country coverage (shares of the covered countries sum to
1 and the caveat says how many countries), duplicate news events (de-duplicated by `event_id` in the consumer and in
Silver), invalid inputs (rejected with a clear error).

## Demo scenarios (synthetic, as of 2026-11-27, 30-day horizon)

| Product @ plant | Scenario | Gap status | Supply gap | Risk (RS-2) |
|---|---|---|---|---|
| MCU001 @ Chennai | normal supply | covered | 0 | 0.24 Low |
| BMS001 @ Pune | low stock | gap | 11,861 | 0.67 High |
| MTR001 @ Bengaluru | late shipment (ETA day 38) | gap | 6,950 | 0.79 High |
| BAT001 @ Pune | concentrated sourcing (83.1% real TradeStat) | covered | 0 | 0.33 Low (drivers still list concentration and port delay) |
| CEL001 @ Chennai | port disruption | gap | 17,862 | 0.81 High |
| CHG001 @ Pune | missing data (no stock snapshot) | no_data | — | Unknown |

## Validation checks

| ID | Check | Severity |
|---|---|---|
| V00 | Raw files match `MANIFEST.sha256` | ERROR |
| V01 | Each maker row: sum of state cells = printed total | ERROR |
| V02 | Each year: sum of totals = sum of cells | ERROR |
| V03 | No rows in public quarantine | ERROR |
| V04 | Unique keys | ERROR |
| V05 | Category table rows, columns and grand total agree | ERROR |
| V06 | Maker-file grand total = category-table grand total | ERROR |
| V07 | Per-state totals agree between the two VAHAN sources | ERROR |
| V08 | TradeStat: one commodity, unique country-month, no nulls | ERROR |
| V09 | Rs and US$ columns use one exchange rate per month (within 0.5%, rows of US$ 5 M or more) | ERROR |
| V10 | Every country has every month | WARN |
| V11 | Data reaches the end month named in the report header | WARN |
| V12 | Maker names that look like the same company | INFO |
| O01 | OEM tables present, non-empty, every row provenance-stamped | ERROR |
| O02 | No OEM rows in quarantine | ERROR |
| O03 | OEM unique keys | ERROR |
| O04 | Every product and supplier id is known | ERROR |
| O05 | Inventory: reserved ≤ on hand, no negatives | ERROR |
| O06 | Demand history has every day | WARN |
| O07 | Latest demand day equals latest stock snapshot day | WARN |
| O08 | Products without an inventory snapshot (tools report no_data) | INFO |

Current result: 21 checks, 19 passed, 0 errors, 2 known warnings (V10: Australia has no row for April 2025; V11: the
report header promises data to November 2026 while the files end in September 2026).
