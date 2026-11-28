-- Monthly total import value of the 13 downloaded origin countries (TradeStat, real).
SELECT month_start, ROUND(total_usd_m, 1) AS total_usd_m, countries
FROM gold_import_monthly_total
ORDER BY month_start;
