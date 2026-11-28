"""MCP server. Start it with:  python -m evsg.mcp_server.server  [--transport stdio|streamable-http]

The LLM never sees raw files. It can only call these seven read-only tools, and each
answer carries its own provenance (source, data quality, formula, caveats).
There is deliberately no tool that sends e-mail or changes anything.
"""
from __future__ import annotations

import argparse

from mcp.server.fastmcp import FastMCP

from evsg.mcp_server import tools
from evsg.mcp_server.store import default_store

mcp = FastMCP("ev-supply-gap", instructions=(
    "You are a procurement decision assistant for an electric two-wheeler maker. Use the tools to get numbers. "
    "Never invent a number. Quote caveats and data_quality from each answer. "
    "Inputs marked user_supplied_scenario are not real measurements."))


@mcp.tool()
def get_market_context(year: int | None = None) -> dict:
    """EV registrations by year (VAHAN, all EV types) and the two-wheeler share. Real, validated data."""
    return tools.get_market_context(default_store(), year)


@mcp.tool()
def get_registration_breakdown(year: int, by: str = "state", top_n: int = 5) -> dict:
    """Top states or makers by EV registrations in a year. by is 'state' or 'maker'."""
    return tools.get_registration_breakdown(default_store(), year, by, top_n)


@mcp.tool()
def get_trade_dependency(year: int | None = None, top_n: int = 5) -> dict:
    """Battery import value by origin country: top country share and HHI concentration (TradeStat)."""
    return tools.get_trade_dependency(default_store(), year, top_n)


@mcp.tool()
def get_import_trend(forecast_months: int = 3) -> dict:
    """Like-for-like import growth and a short forecast of import value, with its backtest error."""
    return tools.get_import_trend(default_store(), forecast_months)


@mcp.tool()
def get_disruptions(location: str | None = None, lookback_days: int = 30) -> dict:
    """Recent supply-chain disruption events for a location, and a heuristic disruption score."""
    return tools.get_disruptions(default_store(), location, lookback_days)


@mcp.tool()
def calculate_supply_gap(component: str, horizon_days: float, forecast_demand_units: float, on_hand_units: float,
                         reserved_units: float = 0, safety_stock_units: float = 0, in_transit: list[dict] | None = None,
                         supplier_lead_time_days: float | None = None, expected_delay_days: float = 0,
                         location: str | None = None, include_safety_stock: bool = True) -> dict:
    """Supply gap (formula SG-1) from the supplied inputs. in_transit is a list of {units, eta_days}."""
    return tools.calculate_supply_gap(default_store(), component, horizon_days, forecast_demand_units, on_hand_units,
                                      reserved_units, safety_stock_units, in_transit, supplier_lead_time_days,
                                      expected_delay_days, location, include_safety_stock)


@mcp.tool()
def get_data_quality() -> dict:
    """Result of the latest validation run: which checks passed and which known gaps exist."""
    return tools.get_data_quality(default_store())


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--transport", default="stdio", choices=["stdio", "sse", "streamable-http"])
    mcp.run(transport=parser.parse_args().transport)


if __name__ == "__main__":
    main()
