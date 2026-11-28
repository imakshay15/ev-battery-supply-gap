-- Share of each origin country in the latest year (TradeStat, real; shares of the 13 covered countries only).
SELECT country, ROUND(usd_m, 1) AS usd_m, ROUND(share * 100, 2) AS share_pct, rank_in_year, months_available
FROM gold_trade_dependency_by_country
WHERE year = (SELECT MAX(year) FROM gold_trade_dependency_by_country)
ORDER BY rank_in_year;
