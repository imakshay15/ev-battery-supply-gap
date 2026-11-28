# Validation report

Status: **PASS_WITH_WARNINGS** (19/21 checks passed, 0 errors, 2 warnings)

| ID | Check | Severity | Result | Expected | Actual |
|---|---|---|---|---|---|
| V00 | Raw files match MANIFEST.sha256 | ERROR | PASS | 21 files unchanged | 21 unchanged |
| V01 | Maker row: sum of state cells equals reported total | ERROR | PASS | 0 mismatches in 4991 maker-year rows | 0 mismatches |
| V02 | Yearly total equals sum of cells | ERROR | PASS | 7 years agree | 7 agree |
| V03 | No rows in quarantine | ERROR | PASS | 0 rows | 0 rows |
| V04 | Unique keys (year, maker[, state]) | ERROR | PASS | 0 duplicates | 0 duplicates |
| V05 | Category table: rows, columns and grand total agree | ERROR | PASS | 0 bad rows, 0 bad columns, grand total equal | 0 bad rows, 0 bad columns, grand 10840647 vs 10840647 |
| V06 | Maker files grand total equals category table grand total | ERROR | PASS | 10840647 | 10840647 |
| V07 | Per-state totals agree between the two VAHAN sources | ERROR | PASS | 36 states agree | 36 agree |
| V08 | TradeStat: one commodity, unique country-month, no nulls | ERROR | PASS | 1 commodity, 0 duplicates, 0 nulls | 1 commodities, 0 duplicates, 0 nulls |
| V09 | Rs and US$ columns use one exchange rate per month | ERROR | PASS | max deviation <= 0.5% | max deviation 0.089% over 376 rows |
| V10 | TradeStat: every country has every month | WARN | FAIL | no missing months | 1 missing country-months |
| V11 | TradeStat: data reaches the end month named in the report header | WARN | FAIL | 2026-11 | 2026-09 |
| V12 | Maker names that look like the same company (suffix differences) | INFO | PASS | informational | 39 groups across all years |
| O01 | OEM tables present, non-empty and provenance-stamped | ERROR | PASS | 0 empty, 0 unstamped | 0 empty, 0 unstamped rows |
| O02 | No OEM rows in quarantine | ERROR | PASS | 0 rows | 0 rows |
| O03 | OEM unique keys | ERROR | PASS | 0 duplicate keys | 0 duplicate keys |
| O04 | Every product and supplier id is known | ERROR | PASS | 0 orphan rows | 0 orphan rows |
| O05 | Inventory: reserved <= on hand, no negatives | ERROR | PASS | 0 rows | 0 rows |
| O06 | Demand history has every day | WARN | PASS | no missing days | 0 missing product-days |
| O07 | Latest demand day equals latest stock snapshot day | WARN | PASS | 2026-11-27 | 2026-11-27 |
| O08 | Products without an inventory snapshot (tools report no_data) | INFO | PASS | informational | 1: CHG001 |

## Details of failed checks
- **V10**: {"AUSTRALIA": ["2025-04"]}
- **V11**: Latest months are not yet published or were not downloaded. Use like-for-like periods.
