# Data contract

## Inputs (real data, in `data/raw/`)

| Source | Files | Grain | Notes |
|---|---|---|---|
| VAHAN maker x state | `maker_stateCode_<year>_all_records.xlsx`, 2020–2026 | one row per maker; one column per state; a `Total` column | All EV types and vehicle categories. Header is on Excel row 3. |
| VAHAN category x state | `vahan_category_state_2020_2026.xlsx` | one row per vehicle category; one column per state; a `Total` column and a `Total` row | Values are text with commas. Covers 2020–2026 together. |
| TradeStat imports | `tradestat_import_<country>.xlsx` (13 files) | one row per month | Commodity "ACCUMULATORS AND BATTERIES". Columns: Rs Crores and US$ Millions. |

The older RTO-level registration files (6 makers) are **not used**: for the same makers they give much lower totals than the maker files
(2024: 408,101 against 1,058,832) and the difference is not explained.

## Tables

| Table | Columns | Key |
|---|---|---|
| `silver_vahan_maker_state` | year, maker, maker_key, state, registrations, source_file, source_row | year, maker, state |
| `silver_vahan_maker_totals` | year, maker, reported_total, source_file, source_row | year, maker |
| `silver_vahan_category_state` | category, state, registrations, is_total_row, is_total_col, source_file | category, state |
| `silver_tradestat_monthly` | country, commodity, year, month, month_start, inr_cr, usd_m, implied_inr_per_usd, report_generated_on, period_text, source_file, source_row | country, month_start |
| `gold_registrations_year` | year, registrations, makers_listed, yoy_growth | year |
| `gold_registrations_state_year` | year, state, registrations, share_of_year | year, state |
| `gold_registrations_maker_year` | year, maker, registrations, share_of_year, rank_in_year | year, maker |
| `gold_category_share` | category, registrations, share | category |
| `gold_import_country_year` | country, year, usd_m, inr_cr, months_available | country, year |
| `gold_import_concentration_year` | year, total_usd_m, top_country, top_share, hhi, countries, months_available | year |
| `gold_import_like_for_like` | year, usd_m_same_months, through_month, yoy_growth | year |
| `gold_import_monthly_total` | month_start, total_usd_m, countries | month_start |

`gold/_meta.json` records the build time, the last TradeStat month, the report date and the VAHAN years.

## Input contract for a manufacturer (supply gap tool)

| Field | Unit | Rule |
|---|---|---|
| component | text | required |
| horizon_days | days | greater than 0 |
| forecast_demand_units | units | 0 or more |
| on_hand_units | units | 0 or more |
| reserved_units | units | 0 or more, not above on_hand |
| safety_stock_units | units | 0 or more |
| in_transit | list of {units, eta_days} | each value 0 or more |
| supplier_lead_time_days | days | optional, 0 or more |
| expected_delay_days | days | 0 or more |

Bad input raises a clear error. The tool never fills a missing value with a guess.
`config/scenario_example.json` is an **example** built from the project plan. It is not real OEM data.

## Events (news)

One JSON object per line: `event_id, published_at (ISO 8601), event_type, location, severity (High|Medium|Low), duration_days, headline`.
If no events are loaded, `get_disruptions` says `no_data`. That is not the same as "no disruption".
