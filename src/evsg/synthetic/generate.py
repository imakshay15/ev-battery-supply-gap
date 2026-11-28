"""Synthetic OEM operational data for the demo. NOT real company data.

Real manufacturers keep demand, stock, purchase orders, shipments and supplier performance in
private ERP/WMS/TMS systems. No public source exists for them, so this module generates a small,
internally consistent data set with a fixed random seed. Every row carries
provenance = "synthetic_demo", and the dashboard and MCP tools repeat that label.

Six demo scenarios are built in, one per product and plant:
  MCU001 @ Chennai    normal supply          stock and on-time shipments cover demand
  BMS001 @ Pune       low stock              stock below demand plus safety stock (plan PDF example)
  MTR001 @ Bengaluru  late shipment          the only inbound order slips past the horizon
  BAT001 @ Pune       concentrated sourcing  every supplier is in one country; stock is ample
  CEL001 @ Chennai    port disruption        Chennai port delay pushes an inbound order past the horizon
  CHG001 @ Pune       missing data           no inventory snapshot exists, so no gap can be computed

Run:  python -m evsg.synthetic.generate --out data/synthetic
"""
from __future__ import annotations

import argparse
import json
from datetime import date, timedelta
from pathlib import Path

import numpy as np
import pandas as pd

SEED = 42
REFERENCE_DATE = date(2026, 11, 27)   # "today" in the synthetic world: last demand day and snapshot date
HISTORY_START = date(2024, 12, 1)
PROVENANCE = "synthetic_demo"
GENERATOR_VERSION = "1.0"

PRODUCTS = [
    # id, name, category, plant, hs_code, unit_cost_inr, criticality, shelf_life_days, preferred, scenario, base_daily_demand
    ("BMS001", "Battery management system", "Electronics", "Pune", "", 4500, "High", 1825, "SUP001", "low_stock", 600),
    ("BAT001", "Lithium-ion battery pack 3 kWh", "Battery", "Pune", "850760", 38000, "Critical", 1095, "SUP004", "concentrated_sourcing", 560),
    ("MCU001", "Motor controller", "Powertrain", "Chennai", "", 6200, "High", 3650, "SUP006", "normal_supply", 290),
    ("MTR001", "Hub motor 3 kW", "Powertrain", "Bengaluru", "", 9800, "Critical", 3650, "SUP008", "late_shipment", 270),
    ("CEL001", "Li-ion cell module (16 cells)", "Battery", "Chennai", "850760", 7400, "Critical", 730, "SUP010", "port_disruption", 1050),
    ("CHG001", "On-board charger", "Electronics", "Pune", "", 5100, "Medium", 3650, "SUP013", "missing_data", 190),
]

SUPPLIERS = [
    # id, name (fictional), product, country, origin_city, destination_port, lead_days, monthly_capacity, unit_cost_inr, declared_reliability, preferred
    ("SUP001", "VoltLogic Electronics (fictional)", "BMS001", "China", "Shenzhen", "JNPT", 18, 50000, 4500, 0.91, True),
    ("SUP002", "Kaveri Embedded Systems (fictional)", "BMS001", "India", "Bengaluru", "", 11, 12000, 5200, 0.89, False),
    ("SUP003", "HanRiver Controls (fictional)", "BMS001", "South Korea", "Busan", "JNPT", 22, 20000, 4900, 0.94, False),
    ("SUP004", "Eastgate Cell Packs (fictional)", "BAT001", "China", "Ningbo", "JNPT", 25, 60000, 38000, 0.90, True),
    ("SUP005", "Pearl Delta Energy (fictional)", "BAT001", "China", "Shenzhen", "JNPT", 28, 30000, 37000, 0.86, False),
    ("SUP006", "Coromandel Drives (fictional)", "MCU001", "India", "Chennai", "", 7, 20000, 6200, 0.95, True),
    ("SUP007", "Formosa Motion (fictional)", "MCU001", "Taiwan", "Taichung", "Chennai", 21, 15000, 5800, 0.92, False),
    ("SUP008", "Changjiang Motors (fictional)", "MTR001", "China", "Changzhou", "Chennai", 24, 25000, 9800, 0.84, True),
    ("SUP009", "Sahyadri E-Motors (fictional)", "MTR001", "India", "Pune", "", 10, 6000, 11200, 0.90, False),
    ("SUP010", "Hanbit Cell Co (fictional)", "CEL001", "South Korea", "Ulsan", "Chennai", 25, 60000, 7400, 0.93, True),
    ("SUP011", "Seto Battery Works (fictional)", "CEL001", "Japan", "Osaka", "Chennai", 30, 25000, 8100, 0.96, False),
    ("SUP012", "Lingnan Cells (fictional)", "CEL001", "China", "Huizhou", "Chennai", 22, 40000, 6900, 0.85, False),
    ("SUP013", "Deccan Power Electronics (fictional)", "CHG001", "India", "Pune", "", 8, 10000, 5100, 0.93, True),
]

# Inventory at REFERENCE_DATE: on_hand, reserved, safety_stock, reorder_point. CHG001 has none (missing-data scenario).
LATEST_STOCK = {
    "BMS001": (8000, 500, 6000, 14000),
    "BAT001": (30000, 2000, 9000, 17000),
    "MCU001": (15000, 1000, 3000, 6000),
    "MTR001": (4000, 0, 2500, 7000),
    "CEL001": (25000, 1500, 8000, 30000),
}

# Open purchase orders at REFERENCE_DATE: product, supplier, units, promised_in_days, eta_in_days, status
OPEN_ORDERS = [
    ("BMS001", "SUP001", 5000, 10, 10, "in_transit"),
    ("BAT001", "SUP004", 15000, 12, 12, "in_transit"),
    ("MCU001", "SUP006", 4000, 5, 5, "in_transit"),
    ("MTR001", "SUP008", 9000, 20, 38, "delayed"),     # supplier pushed the ETA beyond a 30-day horizon
    ("CEL001", "SUP010", 20000, 28, 28, "in_transit"),  # arrives day 28, but Chennai port delay adds days
    ("CHG001", "SUP013", 3000, 6, 6, "in_transit"),
]

PORTS = ["JNPT", "Chennai", "Mundra"]
WEATHER_LOCATIONS = ["Pune", "Chennai", "Bengaluru", "JNPT", "Mundra"]


def _dates(start: date, end: date) -> list[date]:
    return [start + timedelta(days=i) for i in range((end - start).days + 1)]


def demand_history(rng: np.random.Generator, ref: date = REFERENCE_DATE) -> pd.DataFrame:
    days = _dates(ref - (REFERENCE_DATE - HISTORY_START), ref)
    n = len(days)
    t = np.arange(n)
    weekday = np.array([d.weekday() for d in days])
    weekly = np.where(weekday == 6, 0.55, np.where(weekday == 5, 0.85, 1.05))          # Sunday low, Saturday lower
    doy = np.array([d.timetuple().tm_yday for d in days])
    festive = 1 + 0.18 * np.exp(-((doy - 295) ** 2) / (2 * 18 ** 2))                    # Oct-Nov festive season peak
    rows = []
    for pid, _, _, plant, *_rest in PRODUCTS:
        base = dict((p[0], p[-1]) for p in PRODUCTS)[pid]
        growth = (1.0 + 0.22) ** (t / 365.0)                                              # about 22% a year (E2W market grew ~22% FY26)
        level = base / growth[-1] * growth                                                # ends near `base` per day
        noise = rng.normal(1.0, 0.07, n)
        spikes = np.where(rng.random(n) < 0.015, rng.uniform(1.3, 1.8, n), 1.0)          # occasional bulk orders
        units = np.maximum(0, np.round(level * weekly * festive * noise * spikes)).astype(int)
        rows += [{"date": d.isoformat(), "product_id": pid, "location": plant, "demand_units": int(u),
                  "provenance": PROVENANCE} for d, u in zip(days, units)]
    return pd.DataFrame(rows)


def inventory_snapshots(rng: np.random.Generator, ref: date = REFERENCE_DATE) -> pd.DataFrame:
    plant = {p[0]: p[3] for p in PRODUCTS}
    rows = []
    for pid, (on_hand, reserved, safety, rop) in LATEST_STOCK.items():
        for weeks_back in range(8, -1, -1):
            d = ref - timedelta(days=7 * weeks_back)
            drift = 1.0 + 0.04 * weeks_back + rng.normal(0, 0.03)
            oh = int(round(on_hand * drift)) if weeks_back else on_hand
            rows.append({"snapshot_date": d.isoformat(), "product_id": pid, "location": plant[pid],
                         "on_hand_units": oh, "reserved_units": reserved if not weeks_back else int(reserved * drift),
                         "safety_stock_units": safety, "reorder_point_units": rop, "provenance": PROVENANCE})
    return pd.DataFrame(rows)


def supplier_master() -> pd.DataFrame:
    cols = ["supplier_id", "supplier_name", "product_id", "country", "origin_city", "destination_port",
            "contract_lead_time_days", "monthly_capacity_units", "unit_cost_inr", "declared_reliability", "is_preferred"]
    df = pd.DataFrame(SUPPLIERS, columns=cols)
    df["provenance"] = PROVENANCE
    return df


def purchase_orders(rng: np.random.Generator, ref: date = REFERENCE_DATE) -> pd.DataFrame:
    plant = {p[0]: p[3] for p in PRODUCTS}
    rows, n = [], 0
    for sid, _, pid, _, _, port, lead, cap, _, rel, _ in SUPPLIERS:
        d = ref - (REFERENCE_DATE - HISTORY_START)
        while d < ref - timedelta(days=lead + 20):
            n += 1
            qty = int(round(cap * rng.uniform(0.15, 0.35), -1))
            promised = d + timedelta(days=lead)
            late = rng.random() > rel
            actual_lead = lead + (int(rng.integers(2, 9)) if late else int(rng.integers(-2, 1)))
            received = d + timedelta(days=actual_lead)
            rows.append({"po_id": f"PO{n:05d}", "supplier_id": sid, "product_id": pid, "location": plant[pid],
                         "order_date": d.isoformat(), "promised_date": promised.isoformat(),
                         "eta_date": received.isoformat(), "received_date": received.isoformat(),
                         "quantity_units": qty, "status": "received", "destination_port": port, "provenance": PROVENANCE})
            d += timedelta(days=int(rng.integers(26, 36)))
    for pid, sid, units, promised_in, eta_in, status in OPEN_ORDERS:
        n += 1
        lead = next(s[6] for s in SUPPLIERS if s[0] == sid)
        port = next(s[5] for s in SUPPLIERS if s[0] == sid)
        promised = ref + timedelta(days=promised_in)
        rows.append({"po_id": f"PO{n:05d}", "supplier_id": sid, "product_id": pid, "location": plant[pid],
                     "order_date": (promised - timedelta(days=lead)).isoformat(), "promised_date": promised.isoformat(),
                     "eta_date": (ref + timedelta(days=eta_in)).isoformat(), "received_date": "",
                     "quantity_units": units, "status": status, "destination_port": port, "provenance": PROVENANCE})
    return pd.DataFrame(rows)


def port_status(rng: np.random.Generator, ref: date = REFERENCE_DATE) -> pd.DataFrame:
    rows = []
    for d in _dates(ref - timedelta(days=59), ref):
        days_ago = (ref - d).days
        for port in PORTS:
            delay = max(0.0, rng.normal(10, 4))
            if port == "JNPT" and days_ago < 10:
                delay = rng.normal(36, 3)                  # plan PDF: JNPT congestion, about 36 hours
            if port == "Chennai" and days_ago < 6:
                delay = rng.normal(96, 6)                  # cyclone-related disruption at Chennai
            delay = round(float(max(0.0, delay)), 1)
            level = "High" if delay >= 30 else "Medium" if delay >= 15 else "Low"
            status = "Disrupted" if delay >= 72 else "Delayed" if delay >= 24 else "Normal"
            weather = "Cyclone warning" if port == "Chennai" and days_ago < 6 else "Clear"
            rows.append({"date": d.isoformat(), "port": port, "congestion_level": level, "vessel_delay_hours": delay,
                         "container_dwell_days": round(2 + delay / 24, 1), "weather_condition": weather,
                         "port_status": status, "provenance": PROVENANCE})
    return pd.DataFrame(rows)


def weather_daily(rng: np.random.Generator, ref: date = REFERENCE_DATE) -> pd.DataFrame:
    rows = []
    for d in _dates(ref - timedelta(days=89), ref + timedelta(days=7)):
        offset = (d - ref).days
        for loc in WEATHER_LOCATIONS:
            rain = float(max(0.0, rng.gamma(0.6, 6.0) - 2))
            wind = float(rng.normal(14, 4))
            cyclone = flood = 0
            if loc in ("Chennai",) and -5 <= offset <= 2:
                rain, wind, cyclone = float(rng.uniform(120, 190)), float(rng.uniform(55, 80)), 1
                flood = 1 if offset in (-1, 0, 1) else 0
            if loc == "Pune" and offset in (3, 4):
                rain = float(rng.uniform(70, 90))
            rows.append({"date": d.isoformat(), "location": loc, "rainfall_mm": round(rain, 1),
                         "temp_max_c": round(float(rng.normal(30, 2.5)), 1), "wind_speed_kmh": round(max(0.0, wind), 1),
                         "flood_alert": flood, "cyclone_alert": cyclone, "is_forecast": int(offset > 0), "provenance": PROVENANCE})
    return pd.DataFrame(rows)


def product_master() -> pd.DataFrame:
    cols = ["product_id", "product_name", "component_category", "plant_location", "hs_code", "unit_cost_inr",
            "criticality", "shelf_life_days", "preferred_supplier_id", "demo_scenario"]
    df = pd.DataFrame([p[:-1] for p in PRODUCTS], columns=cols)
    df["provenance"] = PROVENANCE
    return df


def generate(out_dir: Path, seed: int = SEED, reference_date: date = REFERENCE_DATE) -> dict:
    """Write the CSVs. `reference_date` is "today" in the synthetic world (default 2026-11-27).
    Re-anchor it to the deployment date so live news and weather line up with the demo stock data."""
    rng = np.random.default_rng(seed)
    ref = reference_date
    out_dir = Path(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    tables = {
        "product_master": product_master(),
        "demand_history": demand_history(rng, ref),
        "inventory_snapshot": inventory_snapshots(rng, ref),
        "supplier_master": supplier_master(),
        "purchase_orders": purchase_orders(rng, ref),
        "port_status": port_status(rng, ref),
        "weather_daily": weather_daily(rng, ref),
    }
    counts = {}
    for name, df in tables.items():
        df.to_csv(out_dir / f"{name}.csv", index=False, lineterminator="\n", float_format="%.4g")
        counts[name] = len(df)
    meta = {"generator": "evsg.synthetic.generate", "version": GENERATOR_VERSION, "seed": seed,
            "reference_date": ref.isoformat(), "history_start": (ref - (REFERENCE_DATE - HISTORY_START)).isoformat(),
            "provenance": PROVENANCE, "row_counts": counts,
            "statement": "Synthetic demo data. Supplier names are fictional. Not real company records."}
    (out_dir / "_generation.json").write_text(json.dumps(meta, indent=2) + "\n")
    return meta


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--out", default="data/synthetic")
    p.add_argument("--seed", type=int, default=SEED)
    p.add_argument("--reference-date", default=REFERENCE_DATE.isoformat(), help="'today' in the synthetic world, YYYY-MM-DD")
    a = p.parse_args()
    print(json.dumps(generate(Path(a.out), a.seed, date.fromisoformat(a.reference_date)), indent=2))


if __name__ == "__main__":
    main()
