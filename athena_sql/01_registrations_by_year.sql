-- EV registrations per year, all EV types (VAHAN, real). The latest year can be partial.
SELECT year, registrations, makers_listed, ROUND(yoy_growth * 100, 1) AS yoy_growth_pct
FROM gold_registrations_year
ORDER BY year;
