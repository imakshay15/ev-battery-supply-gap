-- Battery import concentration by origin (TradeStat, real). VALUE in US$ million, 13 downloaded countries,
-- commodity "accumulators and batteries" (not only lithium-ion). Check months_available for partial years.
SELECT year, ROUND(total_usd_m, 1) AS total_usd_m, top_country, ROUND(top_share * 100, 1) AS top_share_pct,
       ROUND(hhi) AS hhi, countries, months_available
FROM gold_import_concentration_year
ORDER BY year;
