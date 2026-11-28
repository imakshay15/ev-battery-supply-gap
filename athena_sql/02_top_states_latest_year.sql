-- Top 10 states by EV registrations in the most recent year (VAHAN, real).
SELECT state, registrations, ROUND(share_of_year * 100, 2) AS share_pct
FROM gold_registrations_state_year
WHERE year = (SELECT MAX(year) FROM gold_registrations_year)
ORDER BY registrations DESC
LIMIT 10;
