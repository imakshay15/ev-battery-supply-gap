"""The business tools. Plain functions that return JSON-friendly dicts.

Every answer has two parts:
  data        the numbers
  provenance  where they came from, how good they are, and what they do NOT mean
The MCP server (server.py), the dashboard and the tests all call these same functions.
"""
from __future__ import annotations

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
NO_DATA = "no_data"


def load_policy() -> dict:
    with open(config.CONFIG_DIR / "policy.toml", "rb") as fh:
        return tomllib.load(fh)


def _envelope(data: Any, store: GoldStore, tables: list[str], quality: str, formula_id: str | None = None,
              caveats: list[str] | None = None) -> dict:
    return {
        "data": data,
        "provenance": {
            "sources": sorted({"VAHAN" if t.startswith("gold_registrations") or t == "gold_category_share"
                               else "TradeStat" if t.startswith("gold_import") else t for t in tables}),
            "tables": tables,
            "data_quality": quality,
            "formula_id": formula_id,
            "data_as_of": store.meta().get("data_as_of"),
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
def get_trade_dependency(store: GoldStore, year: int | None = None, top_n: int = 5) -> dict:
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
    return _envelope(data, store, ["gold_import_concentration_year", "gold_import_country_year"], REAL, "HHI-1", caveats)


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
    today = today or datetime.now(timezone.utc)
    cutoff = today - timedelta(days=lookback_days)
    all_events = store.events()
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
    data = {"location": location, "lookback_days": lookback_days, "event_count": len(kept),
            "high_severity_count": sum(1 for e in kept if e.get("severity") == "High"),
            "disruption_score": disruption_score(kept, scale), "events": kept}
    return _envelope(data, store, ["events"], "heuristic", "DS-1", [
        "Score is a heuristic (weighted event count), not a probability.",
        "Events come from the rule-based classifier, which can miss or mislabel news.",
    ])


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


TOOL_FUNCTIONS = {
    "get_market_context": get_market_context,
    "get_registration_breakdown": get_registration_breakdown,
    "get_trade_dependency": get_trade_dependency,
    "get_import_trend": get_import_trend,
    "get_disruptions": get_disruptions,
    "calculate_supply_gap": calculate_supply_gap,
    "get_data_quality": get_data_quality,
}
__all__ = ["TOOL_FUNCTIONS", "InputError", *TOOL_FUNCTIONS]
