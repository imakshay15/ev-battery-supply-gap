-- Inbound purchase orders whose ETA plus port delay falls after the 30-day horizon (synthetic data).
SELECT po_id, product_id, location, supplier_id, quantity_units, status, eta_date, eta_days,
       destination_port, port_delay_days, eta_days + port_delay_days AS effective_eta_days
FROM gold_inbound_shipments
WHERE eta_days + port_delay_days > 30
ORDER BY effective_eta_days DESC;
