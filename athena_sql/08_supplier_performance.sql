-- Supplier lead time, on-time rate and spare capacity per product (synthetic order history, fictional suppliers).
SELECT product_id, supplier_id, supplier_name, country, ROUND(avg_lead_time_days, 1) AS avg_lead_days,
       ROUND(on_time_rate * 100, 1) AS on_time_pct, spare_monthly_capacity_units, is_preferred
FROM gold_supplier_performance
ORDER BY product_id, avg_lead_days;
