-- Product supply-risk table. SYNTHETIC demo stock/demand/shipments; trade concentration is real TradeStat.
-- supply_gap_units (SG-1) and risk_score (RS-2, heuristic, not a probability) are separate measures.
SELECT product_id, location, demo_scenario, gap_status,
       ROUND(forecast_demand_units) AS demand_30d, usable_stock_units, arriving_in_time_units,
       ROUND(supply_gap_units) AS supply_gap_units, ROUND(coverage_days, 1) AS coverage_days,
       ROUND(risk_score, 2) AS risk_score, risk_band, risk_missing_inputs, data_quality, real_inputs, risk_drivers
FROM gold_product_supply_risk
ORDER BY risk_score DESC NULLS LAST;
