"""The business tools. Plain functions that return JSON-friendly dicts.

Every answer has two parts:
  data        the numbers
  provenance  where they came from, how good they are, and what they do NOT mean
The MCP server (server.py), the dashboard and the tests all call these same functions.
"""
from __future__ import annotations

import json
import tomllib
from datetime import datetime, timedelta, timezone
from typing import Any

import pandas as pd

from evsg import config
from evsg.forecast.baseline import forecast_with_best
from evsg.mcp_server.store import GoldStore
from evsg.metrics.supply_gap import (InputError, SupplyPosition, calculate_supply_gap as _gap,
                                     risk_score as _risk, shipments_from)
from evsg.news.classifier import disruption_score

REAL = "real_verified"          # real public data that passed the validation checks
SCENARIO = "user_supplied_scenario"  # numbers typed in by the user, not measured data
SYNTHETIC = "synthetic_demo"    # generated OEM demo data (no public source exists for it)
HEURISTIC = "heuristic"         # a transparent rule-based score, not a measurement or a probability
NO_DATA = "no_data"

_SOURCE_NAMES = {
    "gold_registrations": "VAHAN", "gold_category_share": "VAHAN", "gold_import": "TradeStat",
    "gold_trade_dependency": "TradeStat", "gold_product_trade_map": "TradeStat + synthetic supplier master",
    "gold_disruption": "News (GDELT / Kafka stream)", "events": "News (GDELT / Kafka stream)",
    "gold_port": "Synthetic OEM demo data (port status)", "gold_weather": "Open-Meteo or synthetic weather",
}
SYNTHETIC_CAVEAT = ("Demand, stock, suppliers, purchase orders and port status are SYNTHETIC demo data "
                    "(evsg.synthetic.generate, fictional suppliers). They are not real company records.")


def load_policy() -> dict:
    with open(config.CONFIG_DIR / "policy.toml", "rb") as fh:
        return tomllib.load(fh)


def _envelope(data: Any, store: GoldStore, tables: list[str], quality: str, formula_id: str | None = None,
              caveats: list[str] | None = None) -> dict:
    return {
        "data": data,
        "provenance": {
            "sources": sorted({next((v for k, v in _SOURCE_NAMES.items() if t.startswith(k)), "Synthetic OEM demo data")
                               for t in tables}),
            "tables": tables,
            "data_quality": quality,
            "formula_id": formula_id,
            "data_as_of": store.meta().get("data_as_of"),
            "gold_built_at_utc": store.meta().get("built_at_utc"),
            "caveats": caveats or [],
        },
    }


def _records(df: pd.DataFrame) -> list[dict]:
    return [{k: (None if pd.isna(v) else (v.item() if hasattr(v, "item") else v)) for k, v in row.items()}
            for row in df.to_dict("records")]


# --- 1. demand context ------------------------------------------------------------
def get_market_context(store: GoldStore, year: int | None = None) -> dict:
    by_year = store.table("gold_registrations_year").sort_values("year")
    if year is not None:
        by_year = by_year[by_year["year"] == year]
        if by_year.empty:
            raise ValueError(f"No registration data for year {year}.")
    cat = store.table("gold_category_share")
    two_w = cat[cat["category"] == "TWO WHEELER(NT)"]
    data = {
        "registrations_by_year": _records(by_year),
        "two_wheeler_non_transport_share_2020_2026": float(two_w["share"].iloc[0]) if len(two_w) else None,
        "all_categories_total_2020_2026": int(cat["registrations"].sum()),
    }
    return _envelope(data, store, ["gold_registrations_year", "gold_category_share"], REAL, caveats=[
        "Counts all EV types and vehicle categories, by calendar year.",
        "The latest year may be incomplete. Check data_as_of before comparing with earlier years.",
        "This is market registrations, not any one manufacturer's battery demand.",
    ])


def get_registration_breakdown(store: GoldStore, year: int, by: str = "state", top_n: int = 5) -> dict:
    if by not in ("state", "maker"):
        raise ValueError("by must be 'state' or 'maker'.")
    if not 1 <= top_n <= 50:
        raise ValueError("top_n must be between 1 and 50.")
    name = "gold_registrations_state_year" if by == "state" else "gold_registrations_maker_year"
    df = store.table(name)
    df = df[df["year"] == year].sort_values("registrations", ascending=False).head(top_n)
    if df.empty:
        raise ValueError(f"No data for year {year}.")
    return _envelope({"year": year, "by": by, "top": _records(df)}, store, [name], REAL, caveats=[
        "Maker totals include every vehicle type the maker registered (two, three and four wheelers).",
    ] if by == "maker" else [])


# --- 2. import dependency -----------------------------------------------------------
def get_trade_dependency(store: GoldStore, year: int | None = None, top_n: int = 5, product_id: str | None = None) -> dict:
    conc = store.table("gold_import_concentration_year").sort_values("year")
    year = int(year) if year is not None else int(conc["year"].max())
    row = conc[conc["year"] == year]
    if row.empty:
        raise ValueError(f"No import data for year {year}.")
    cy = store.table("gold_import_country_year")
    cy = cy[cy["year"] == year].sort_values("usd_m", ascending=False).head(top_n)
    tot = float(row["total_usd_m"].iloc[0])
    cy = cy.assign(share=cy["usd_m"] / tot)
    months = int(row["months_available"].iloc[0])
    caveats = [
        "Values are US$ millions, not quantities. Price changes look like volume changes.",
        f"Covers only the {int(row['countries'].iloc[0])} origin countries that were downloaded. Shares are shares of these, not of all India imports.",
        f"Commodity label is '{store.meta().get('commodity_label')}'. It includes lead-acid and other batteries, not only lithium-ion.",
        "Concentration is by origin country. It is not the share of supply that is imported.",
    ]
    if months < 12:
        caveats.append(f"Year {year} has only {months} months of data. Compare with the same months of other years.")
    data = {
        "year": year, "months_available": months,
        "total_usd_m": tot, "top_country": row["top_country"].iloc[0], "top_share": float(row["top_share"].iloc[0]),
        "hhi": float(row["hhi"].iloc[0]),
        "top_countries": _records(cy[["country", "usd_m", "share"]]),
        "concentration_by_year": _records(conc[["year", "top_country", "top_share", "hhi", "months_available"]]),
    }
    tables = ["gold_import_concentration_year", "gold_import_country_year"]
    if product_id is not None:
        m = _product_row(store, "gold_product_trade_map", product_id)
        if m is None:
            raise ValueError(f"Unknown product_id '{product_id}'.")
        data["product_mapping"] = m
        tables.append("gold_product_trade_map")
        if not m.get("trade_data_source"):
            caveats.append(f"{product_id} has no HS code covered by the trade data. The figures above are for batteries "
                           "in general and do NOT describe this product's sourcing.")
    return _envelope(data, store, tables, REAL, "HHI-1", caveats)


def get_import_trend(store: GoldStore, forecast_months: int = 3) -> dict:
    if not 1 <= forecast_months <= 6:
        raise ValueError("forecast_months must be between 1 and 6.")
    lfl = store.table("gold_import_like_for_like").sort_values("year")
    monthly = store.table("gold_import_monthly_total").sort_values("month_start")
    series = pd.Series(monthly["total_usd_m"].to_numpy(float),
                       index=pd.DatetimeIndex(pd.to_datetime(monthly["month_start"]), freq="MS"))
    fc = forecast_with_best(series, horizon=forecast_months)
    data = {"like_for_like": _records(lfl), "forecast": fc}
    return _envelope(data, store, ["gold_import_like_for_like", "gold_import_monthly_total"], REAL, "FC-1", [
        "Forecast is for total import VALUE (US$ millions) of the downloaded countries, not component units.",
        "The model is chosen by backtest error (WAPE, lower is better). Treat it as a rough guide, not a promise.",
        "Only about 70 monthly points exist, so uncertainty is large. See backtest.",
    ])


# --- 3. disruptions -----------------------------------------------------------------
def get_disruptions(store: GoldStore, location: str | None = None, lookback_days: int = 30,
                    today: datetime | None = None) -> dict:
    if lookback_days < 1:
        raise ValueError("lookback_days must be at least 1.")
    if not 1 <= lookback_days <= 365:
        raise ValueError("lookback_days must be between 1 and 365.")
    today = today or datetime.now(timezone.utc)
    cutoff = today - timedelta(days=lookback_days)
    all_events = _all_events(store)
    if not all_events:
        return _envelope({"location": location, "events": [], "disruption_score": None}, store, ["events"], NO_DATA, "DS-1",
                         ["No events are loaded, so no disruption signal exists. This is not the same as 'no disruption'."])
    kept = []
    for e in all_events:
        ts = datetime.fromisoformat(str(e["published_at"]).replace("Z", "+00:00"))
        ts = ts if ts.tzinfo else ts.replace(tzinfo=timezone.utc)
        if ts >= cutoff and (location is None or str(e.get("location", "")).lower() == location.lower()):
            kept.append(e)
    scale = load_policy()["thresholds"]["disruption_scale"]
    for e in kept:
        e.setdefault("provenance", "synthetic_demo" if "synthetic" in str(e.get("source", "")) else "unknown")
    data = {"location": location, "lookback_days": lookback_days, "event_count": len(kept),
            "provenance_counts": {p: sum(1 for e in kept if e["provenance"] == p) for p in sorted({e["provenance"] for e in kept})},
            "high_severity_count": sum(1 for e in kept if e.get("severity") == "High"),
            "disruption_score": disruption_score(kept, scale), "events": kept}
    return _envelope(data, store, ["events"], "heuristic", "DS-1", [
        "Score is a heuristic (weighted event count), not a probability.",
        "Events come from the rule-based classifier, which can miss or mislabel news.",
    ])


def _all_events(store: GoldStore) -> list[dict]:
    """Classified events from the streaming output folder plus gold_disruption_events, de-duplicated by event_id."""
    rows = {e.get("event_id") or json.dumps(e, sort_keys=True): e for e in store.events()}
    try:
        g = store.table("gold_disruption_events")
        for r in _records(g):
            r["published_at"] = str(r["published_at"])
            rows.setdefault(r["event_id"], r)
    except FileNotFoundError:
        pass
    return list(rows.values())


# --- 4. supply gap ------------------------------------------------------------------
def calculate_supply_gap(store: GoldStore, component: str, horizon_days: float, forecast_demand_units: float,
                         on_hand_units: float, reserved_units: float = 0, safety_stock_units: float = 0,
                         in_transit: list[dict] | None = None, supplier_lead_time_days: float | None = None,
                         expected_delay_days: float = 0, location: str | None = None,
                         include_safety_stock: bool = True) -> dict:
    """Supply gap from numbers the caller supplies, plus a risk score using real import concentration."""
    pos = SupplyPosition(component=component, horizon_days=horizon_days, forecast_demand_units=forecast_demand_units,
                         on_hand_units=on_hand_units, reserved_units=reserved_units, safety_stock_units=safety_stock_units,
                         in_transit=shipments_from(in_transit or []), supplier_lead_time_days=supplier_lead_time_days,
                         expected_delay_days=expected_delay_days)
    result = _gap(pos, include_safety_stock)

    policy = load_policy()
    conc = None
    try:
        conc = get_trade_dependency(store)["data"]
    except FileNotFoundError:
        pass
    disr = get_disruptions(store, location=location)["data"].get("disruption_score")
    ratio = (result["supply_gap_units"] / forecast_demand_units) if forecast_demand_units > 0 else None
    result["risk"] = _risk(ratio, result["coverage_shorter_than_reorder_window"],
                           conc["top_share"] if conc else None, disr, policy["risk_weights"])
    result["import_concentration"] = None if not conc else {
        "year": conc["year"], "top_country": conc["top_country"], "top_share": conc["top_share"],
        "high": conc["top_share"] >= policy["thresholds"]["concentration_high"],
        "threshold": policy["thresholds"]["concentration_high"],
    }
    return _envelope(result, store, ["gold_import_concentration_year"] if conc else [], SCENARIO, "SG-1+RS-1", [
        "Demand, stock, shipments and lead time are inputs supplied by the caller. They are not measured by this system.",
        "Import concentration is real data about batteries in general, not about this component.",
        "The risk score is a heuristic, not a probability.",
    ])


# --- 5. data quality ----------------------------------------------------------------
def get_data_quality(store: GoldStore) -> dict:
    report = store.validation_report()
    if report is None:
        return _envelope({"status": "UNKNOWN", "reason": "No validation report found. Run the pipeline."}, store, [], NO_DATA)
    failed = [{"id": c["id"], "severity": c["severity"], "name": c["name"], "actual": c["actual"], "detail": c["detail"]}
              for c in report["checks"] if not c["passed"]]
    return _envelope({"summary": report["summary"], "failed_checks": failed}, store, [], REAL)




# --- 6. product-level tools (curated Gold tables built by jobs 02-08) --------------------------------------
_ID = __import__("re").compile(r"^[A-Z0-9]{3,12}$")


def _check_product(product_id: str) -> str:
    pid = str(product_id or "").strip().upper()
    if not _ID.match(pid):
        raise ValueError("product_id must be 3-12 letters/digits, for example BMS001.")
    return pid


def _product_row(store: GoldStore, table: str, product_id: str, location: str | None = None) -> dict | None:
    df = store.table(table)
    df = df[df["product_id"] == product_id]
    if location is not None and "location" in df.columns:
        df = df[df["location"].str.lower() == str(location).lower()]
    rows = _records(df)
    return rows[0] if rows else None


def list_products(store: GoldStore) -> dict:
    """Product ids, plants and demo scenarios available to the other product tools."""
    df = store.table("gold_product_supply_risk")[["product_id", "product_name", "location", "demo_scenario", "gap_status", "risk_band"]]
    return _envelope({"products": _records(df.sort_values("product_id"))}, store, ["gold_product_supply_risk"], SYNTHETIC,
                     caveats=[SYNTHETIC_CAVEAT])


def get_product_demand(store: GoldStore, product_id: str, location: str | None = None, forecast_days: int = 30) -> dict:
    pid = _check_product(product_id)
    if not 1 <= int(forecast_days) <= 90:
        raise ValueError("forecast_days must be between 1 and 90.")
    fc = _product_row(store, "gold_demand_forecast", pid, location)
    if fc is None:
        return _envelope({"product_id": pid, "location": location, "forecast": None}, store, ["gold_demand_forecast"], NO_DATA,
                         "FD-1", [f"No demand history for {pid}{' at ' + location if location else ''}. Nothing is estimated."])
    daily = store.table("gold_product_daily_demand")
    daily = daily[(daily["product_id"] == pid) & (daily["location"] == fc["location"])].sort_values("date")
    last = _records(daily.tail(1))[0] if len(daily) else {}
    bt = store.table("gold_demand_forecast_backtest")
    bt = bt[(bt["product_id"] == pid) & (bt["location"] == fc["location"])].sort_values("mean_wape")
    scaled = int(forecast_days) != int(fc["horizon_days"])
    units = fc["daily_rate"] * int(forecast_days) if scaled else fc["forecast_units"]
    data = {"product_id": pid, "location": fc["location"], "forecast_days": int(forecast_days),
            "forecast_demand_units": round(units), "daily_rate_units": fc["daily_rate"], "model": fc["model"],
            "backtest_mean_wape": fc["best_mean_wape"], "backtest": _records(bt[["model", "folds", "mean_wape", "worst_wape"]]),
            "recent": {k: last.get(k) for k in ("date", "demand_units", "avg_7d", "avg_28d", "demand_growth_28d")},
            "calculation": ("forecast_units of the model chosen by backtest" if not scaled else
                            f"daily_rate x {int(forecast_days)} days (model was fitted for {fc['horizon_days']} days)")}
    return _envelope(data, store, ["gold_demand_forecast", "gold_product_daily_demand", "gold_demand_forecast_backtest"], SYNTHETIC, "FD-1", [
        SYNTHETIC_CAVEAT, "Forecast of component UNITS from synthetic daily history. It is not the TradeStat import-value forecast.",
        "WAPE is measured on the same synthetic series. It shows the method works, not real-world accuracy."])


def get_inventory_status(store: GoldStore, product_id: str, location: str | None = None) -> dict:
    pid = _check_product(product_id)
    row = _product_row(store, "gold_inventory_coverage", pid, location)
    if row is None:
        return _envelope({"product_id": pid, "location": location, "inventory": None}, store, ["gold_inventory_coverage"], NO_DATA,
                         "IC-1", [f"No inventory snapshot exists for {pid}. Stock is unknown and is NOT assumed to be zero."])
    ship = store.table("gold_inbound_shipments")
    ship = ship[(ship["product_id"] == pid) & (ship["location"] == row["location"])]
    keep = ["po_id", "supplier_id", "quantity_units", "status", "eta_date", "eta_days", "destination_port", "port_delay_days"]
    data = {**{k: row[k] for k in ("product_id", "location", "snapshot_date", "snapshot_age_days", "on_hand_units", "reserved_units",
                                    "usable_units", "safety_stock_units", "reorder_point_units", "avg_daily_demand_28d",
                                    "coverage_days", "below_safety_stock", "below_reorder_point")},
            "in_transit_units": int(ship["quantity_units"].sum()) if len(ship) else 0,
            "inbound_shipments": _records(ship[keep].sort_values("eta_days"))}
    return _envelope(data, store, ["gold_inventory_coverage", "gold_inbound_shipments"], SYNTHETIC, "IC-1", [
        SYNTHETIC_CAVEAT, "coverage_days = usable stock / average daily demand of the last 28 days (actuals, not forecast)."])


def get_port_status(store: GoldStore, port: str) -> dict:
    from evsg.metrics.supply_gap import expected_delay_days
    name = str(port or "").strip()
    alias = {"nhava sheva": "JNPT", "jnpa": "JNPT", "chennai port": "Chennai", "madras": "Chennai"}
    name = alias.get(name.lower(), name)
    df = store.table("gold_port_features")
    hit = df[df["port"].str.lower() == name.lower()]
    if hit.empty:
        return _envelope({"port": name, "status": None, "known_ports": sorted(df["port"])}, store, ["gold_port_features"], NO_DATA,
                         "ED-1", [f"No status data for port '{name}'."])
    r = _records(hit)[0]
    r["expected_delay_days_for_inbound"] = expected_delay_days(r["latest_delay_hours"])
    return _envelope(r, store, ["gold_port_features"], SYNTHETIC, "ED-1", [
        SYNTHETIC_CAVEAT, "expected_delay_days = ceil(latest vessel delay hours / 24) (rule ED-1)."])


def get_supply_risk(store: GoldStore, product_id: str, location: str | None = None) -> dict:
    pid = _check_product(product_id)
    r = _product_row(store, "gold_product_supply_risk", pid, location)
    if r is None:
        raise ValueError(f"Unknown product_id '{pid}'. Call list_products.")
    keep = ["product_id", "product_name", "location", "as_of_date", "horizon_days", "demo_scenario", "forecast_demand_units",
            "forecast_model", "on_hand_units", "reserved_units", "usable_stock_units", "safety_stock_units", "in_transit_units",
            "arriving_in_time_units", "arriving_too_late_units", "expected_delay_days", "inbound_ports", "port_delay_hours",
            "supplier_lead_time_days", "lead_time_basis", "coverage_days", "reorder_window_days",
            "coverage_shorter_than_reorder_window", "supply_gap_units", "gap_status", "import_concentration",
            "import_concentration_source", "disruption_score", "port_delay_score", "weather_severity_next7d", "weather_score",
            "risk_score", "risk_band", "risk_missing_inputs", "data_quality", "real_inputs"]
    data = {k: r.get(k) for k in keep}
    data["risk_contributions"] = json.loads(r.get("risk_contributions_json") or "{}")
    data["risk_drivers"] = [d for d in (r.get("risk_drivers") or "").split(" | ") if d]
    data["suggested_actions_for_human_review"] = [a for a in (r.get("suggested_actions") or "").split(" | ") if a]
    data["gap_formula"] = "gap = max(0, demand + safety_stock - (on_hand - reserved) - units arriving by day horizon after delay)"
    quality = NO_DATA if r.get("gap_status") == "no_data" else SYNTHETIC
    return _envelope(data, store, ["gold_product_supply_risk"], quality, "SG-1+RS-2", [
        SYNTHETIC_CAVEAT,
        "risk_score is a heuristic weighted score (RS-2), NOT a probability of a stock-out. Weights are design choices.",
        "Supply gap and risk score are separate: a product can carry risk without a gap, or a gap without external risk.",
        "Suggested actions are rule-based prompts for a buyer. Nothing is ordered or sent by this system."])


def calculate_product_supply_gap(store: GoldStore, product_id: str, location: str | None = None, forecast_horizon: int = 30,
                                 scenario_inputs: dict | None = None) -> dict:
    """SG-1 for a product from the curated tables, optionally with what-if overrides."""
    allowed = {"forecast_demand_units", "on_hand_units", "reserved_units", "safety_stock_units", "expected_delay_days",
               "supplier_lead_time_days", "in_transit"}
    pid = _check_product(product_id)
    overrides = dict(scenario_inputs or {})
    unknown = set(overrides) - allowed
    if unknown:
        raise ValueError(f"Unknown scenario_inputs {sorted(unknown)}. Allowed: {sorted(allowed)}.")
    if not 1 <= int(forecast_horizon) <= 90:
        raise ValueError("forecast_horizon must be between 1 and 90 days.")
    r = _product_row(store, "gold_product_supply_risk", pid, location)
    if r is None:
        raise ValueError(f"Unknown product_id '{pid}'. Call list_products.")
    h = int(forecast_horizon)
    base = {"forecast_demand_units": None if r.get("forecast_demand_units") is None else
            (r["forecast_demand_units"] if h == int(r["horizon_days"]) else r["forecast_demand_units"] / r["horizon_days"] * h),
            "on_hand_units": r.get("on_hand_units"), "reserved_units": r.get("reserved_units"),
            "safety_stock_units": r.get("safety_stock_units"), "expected_delay_days": r.get("expected_delay_days") or 0.0,
            "supplier_lead_time_days": r.get("supplier_lead_time_days"),
            "in_transit": [{"units": x["quantity_units"], "eta_days": x["eta_days"]} for x in json.loads(r.get("shipments_json") or "[]")]}
    inputs = {**base, **overrides}
    missing = [k for k in ("forecast_demand_units", "on_hand_units", "reserved_units", "safety_stock_units") if inputs[k] is None]
    if missing:
        return _envelope({"product_id": pid, "location": r["location"], "supply_gap_units": None, "missing_inputs": missing},
                         store, ["gold_product_supply_risk"], NO_DATA, "SG-1",
                         [f"Cannot compute a gap: {', '.join(missing)} unknown. Supply them in scenario_inputs to run a what-if."])
    pos = SupplyPosition(component=pid, horizon_days=h, forecast_demand_units=float(inputs["forecast_demand_units"]),
                         on_hand_units=float(inputs["on_hand_units"]), reserved_units=float(inputs["reserved_units"]),
                         safety_stock_units=float(inputs["safety_stock_units"]), in_transit=shipments_from(inputs["in_transit"]),
                         supplier_lead_time_days=inputs["supplier_lead_time_days"],
                         expected_delay_days=float(inputs["expected_delay_days"]))
    result = _gap(pos)
    result.update({"location": r["location"], "overridden_inputs": sorted(overrides),
                   "input_sources": {k: ("scenario_input" if k in overrides else "gold_product_supply_risk") for k in base}})
    return _envelope(result, store, ["gold_product_supply_risk"], SCENARIO if overrides else SYNTHETIC, "SG-1", [
        SYNTHETIC_CAVEAT, "Inputs listed in overridden_inputs are what-if values supplied by the caller."])


def get_alternative_supplier(store: GoldStore, product_id: str, current_supplier: str | None = None,
                             min_on_time_rate: float | None = None, max_lead_time_days: float | None = None) -> dict:
    pid = _check_product(product_id)
    th = load_policy()["product_thresholds"]
    min_ot = th["alt_supplier_min_on_time"] if min_on_time_rate is None else float(min_on_time_rate)
    max_lead = th["alt_supplier_max_lead_days"] if max_lead_time_days is None else float(max_lead_time_days)
    sp = store.table("gold_supplier_performance")
    sp = sp[sp["product_id"] == pid]
    if sp.empty:
        raise ValueError(f"No suppliers known for '{pid}'.")
    cur = None
    if current_supplier is None:
        pref = sp[sp["is_preferred"]]
        current_supplier = pref["supplier_id"].iloc[0] if len(pref) else None
    if current_supplier is not None:
        hit = sp[sp["supplier_id"] == current_supplier]
        if hit.empty:
            raise ValueError(f"Supplier '{current_supplier}' does not supply {pid}.")
        cur = _records(hit)[0]
    out, rejected = [], []
    for s_ in _records(sp[sp["supplier_id"] != current_supplier]):
        reasons = []
        if (s_.get("spare_monthly_capacity_units") or 0) <= 0:
            reasons.append("no spare capacity")
        if s_.get("on_time_rate") is None or s_["on_time_rate"] < min_ot:
            reasons.append(f"on-time rate below {min_ot:.0%}")
        lead = s_.get("avg_lead_time_days") or s_.get("contract_lead_time_days")
        if lead is None or lead > max_lead:
            reasons.append(f"lead time above {max_lead:g} days")
        item = {k: s_.get(k) for k in ("supplier_id", "supplier_name", "country", "destination_port", "avg_lead_time_days",
                                        "on_time_rate", "spare_monthly_capacity_units", "unit_cost_inr")}
        item["different_country_from_current"] = bool(cur) and s_["country"] != cur["country"]
        (rejected if reasons else out).append({**item, **({"rejected_because": reasons} if reasons else {})})
    out.sort(key=lambda x: (not x["different_country_from_current"], x["avg_lead_time_days"] or 1e9))
    return _envelope({"product_id": pid, "current_supplier": cur and {k: cur[k] for k in ("supplier_id", "country", "avg_lead_time_days", "on_time_rate")},
                      "filters": {"min_on_time_rate": min_ot, "max_lead_time_days": max_lead, "spare_capacity": "> 0"},
                      "alternatives": out, "rejected": rejected}, store, ["gold_supplier_performance"], SYNTHETIC, "AS-1", [
        SYNTHETIC_CAVEAT, "Supplier names are fictional. On-time rate and lead time are computed from synthetic order history.",
        "A shortlist for a buyer to review. No supplier is contacted and no order is placed."])


TOOL_FUNCTIONS = {
    "get_market_context": get_market_context,
    "get_registration_breakdown": get_registration_breakdown,
    "get_trade_dependency": get_trade_dependency,
    "get_import_trend": get_import_trend,
    "get_local_disruptions": get_disruptions,
    "calculate_supply_gap": calculate_supply_gap,
    "get_data_quality": get_data_quality,
    "list_products": list_products,
    "get_product_demand": get_product_demand,
    "get_inventory_status": get_inventory_status,
    "get_port_status": get_port_status,
    "get_supply_risk": get_supply_risk,
    "calculate_product_supply_gap": calculate_product_supply_gap,
    "get_alternative_supplier": get_alternative_supplier,
}
get_local_disruptions = get_disruptions
__all__ = ["TOOL_FUNCTIONS", "InputError", "get_disruptions", *TOOL_FUNCTIONS]
