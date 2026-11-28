"""MCP server: the only way an LLM reaches the data. Read-only tools; every answer carries provenance.

Transports
  stdio (default)   python -m evsg.mcp_server.server
                    The MCP client starts the server as a local process. Recommended: run it on your
                    laptop against a read-only copy of Gold (python -m evsg.mcp_server.sync_gold).
  http              python -m evsg.mcp_server.server --transport http --host 127.0.0.1 --port 8765
                    Streamable HTTP with a mandatory bearer token (EVSG_MCP_TOKEN, or an SSM
                    SecureString named by EVSG_MCP_TOKEN_PARAM). On EC2 the port is published on
                    127.0.0.1 only and reached through SSM port forwarding. It is never exposed to the internet.

There is deliberately no tool that sends e-mail, places orders or changes data.
"""
from __future__ import annotations

import argparse
import hmac
import os

from mcp.server.fastmcp import FastMCP

from evsg.mcp_server import tools
from evsg.mcp_server.store import default_store

mcp = FastMCP("ev-supply-gap", instructions=(
    "You are a procurement decision assistant for an Indian electric two-wheeler maker. Use the tools for every "
    "project-specific number and never invent one (stock, lead time, units, capacity, probabilities). Quote data_quality "
    "and caveats from each answer: real_verified = validated public data; synthetic_demo = generated demo data, not real "
    "company records; user_supplied_scenario = what-if inputs; heuristic = a rule-based score, not a probability; "
    "no_data = unknown, say so. Explain the supply gap, its drivers and possible actions for a human buyer to review. "
    "You cannot place orders or contact suppliers."))


@mcp.tool()
def get_market_context(year: int | None = None) -> dict:
    """EV registrations by year (VAHAN, all EV types) and the two-wheeler share. Real, validated data."""
    return tools.get_market_context(default_store(), year)


@mcp.tool()
def get_registration_breakdown(year: int, by: str = "state", top_n: int = 5) -> dict:
    """Top states or makers by EV registrations in a year. by is 'state' or 'maker'."""
    return tools.get_registration_breakdown(default_store(), year, by, top_n)


@mcp.tool()
def get_trade_dependency(year: int | None = None, top_n: int = 5, product_id: str | None = None) -> dict:
    """Battery import value by origin country: top country share and HHI (TradeStat, real). With product_id,
    also says whether that product's HS code is covered by the trade data."""
    return tools.get_trade_dependency(default_store(), year, top_n, product_id)


@mcp.tool()
def get_import_trend(forecast_months: int = 3) -> dict:
    """Like-for-like import growth and a short forecast of import VALUE (not units), with its backtest error."""
    return tools.get_import_trend(default_store(), forecast_months)


@mcp.tool()
def get_local_disruptions(location: str | None = None, lookback_days: int = 30) -> dict:
    """Recent supply-chain disruption events (from news) for a location and a heuristic disruption score."""
    return tools.get_disruptions(default_store(), location, lookback_days)


@mcp.tool()
def calculate_supply_gap(component: str, horizon_days: float, forecast_demand_units: float, on_hand_units: float,
                         reserved_units: float = 0, safety_stock_units: float = 0, in_transit: list[dict] | None = None,
                         supplier_lead_time_days: float | None = None, expected_delay_days: float = 0,
                         location: str | None = None, include_safety_stock: bool = True) -> dict:
    """Supply gap (formula SG-1) from numbers the user types in. in_transit is a list of {units, eta_days}."""
    return tools.calculate_supply_gap(default_store(), component, horizon_days, forecast_demand_units, on_hand_units,
                                      reserved_units, safety_stock_units, in_transit, supplier_lead_time_days,
                                      expected_delay_days, location, include_safety_stock)


@mcp.tool()
def get_data_quality() -> dict:
    """Result of the latest validation run: which checks passed and which known gaps exist."""
    return tools.get_data_quality(default_store())


@mcp.tool()
def list_products() -> dict:
    """Product ids, plants and demo scenarios available to the product tools (synthetic demo data)."""
    return tools.list_products(default_store())


@mcp.tool()
def get_product_demand(product_id: str, location: str | None = None, forecast_days: int = 30) -> dict:
    """Forecast component demand in units for 1-90 days, with the backtest that chose the model."""
    return tools.get_product_demand(default_store(), product_id, location, forecast_days)


@mcp.tool()
def get_inventory_status(product_id: str, location: str | None = None) -> dict:
    """Latest stock snapshot (on hand, reserved, safety stock), coverage days and inbound shipments."""
    return tools.get_inventory_status(default_store(), product_id, location)


@mcp.tool()
def get_port_status(port: str) -> dict:
    """Latest congestion, vessel delay and status for a port (JNPT, Chennai, Mundra)."""
    return tools.get_port_status(default_store(), port)


@mcp.tool()
def get_supply_risk(product_id: str, location: str | None = None) -> dict:
    """Supply gap, heuristic risk score (RS-2) with its drivers, and rule-based suggested actions for a product."""
    return tools.get_supply_risk(default_store(), product_id, location)


@mcp.tool()
def calculate_product_supply_gap(product_id: str, location: str | None = None, forecast_horizon: int = 30,
                                 scenario_inputs: dict | None = None) -> dict:
    """SG-1 for a product from the curated tables. scenario_inputs can override forecast_demand_units, on_hand_units,
    reserved_units, safety_stock_units, expected_delay_days, supplier_lead_time_days or in_transit for a what-if."""
    return tools.calculate_product_supply_gap(default_store(), product_id, location, forecast_horizon, scenario_inputs)


@mcp.tool()
def get_alternative_supplier(product_id: str, current_supplier: str | None = None, min_on_time_rate: float | None = None,
                             max_lead_time_days: float | None = None) -> dict:
    """Other suppliers of the same product with spare capacity, acceptable on-time rate and lead time."""
    return tools.get_alternative_supplier(default_store(), product_id, current_supplier, min_on_time_rate, max_lead_time_days)


# --- authenticated HTTP transport ------------------------------------------------------------------------
class BearerAuth:
    """Pure ASGI middleware: every HTTP request must carry `Authorization: Bearer <token>`."""

    def __init__(self, app, token: str):
        if not token or len(token) < 24:
            raise ValueError("MCP token missing or shorter than 24 characters.")
        self.app, self.token = app, token.encode()

    async def __call__(self, scope, receive, send):
        if scope["type"] == "http":
            headers = dict(scope.get("headers") or [])
            got = headers.get(b"authorization", b"")
            ok = got.startswith(b"Bearer ") and hmac.compare_digest(got[7:].strip(), self.token)
            if not ok:
                await send({"type": "http.response.start", "status": 401,
                            "headers": [(b"content-type", b"application/json"), (b"www-authenticate", b"Bearer")]})
                await send({"type": "http.response.body", "body": b'{"error":"unauthorized"}'})
                return
        await self.app(scope, receive, send)


def resolve_token() -> str:
    token = os.environ.get("EVSG_MCP_TOKEN", "")
    param = os.environ.get("EVSG_MCP_TOKEN_PARAM")
    if not token and param:
        import boto3  # instance role on EC2; never a stored key
        token = boto3.client("ssm").get_parameter(Name=param, WithDecryption=True)["Parameter"]["Value"]
    return token


def http_app(token: str):
    return BearerAuth(mcp.streamable_http_app(), token)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--transport", default="stdio", choices=["stdio", "http"])
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8765)
    args = parser.parse_args()
    if args.transport == "stdio":
        mcp.run(transport="stdio")
        return
    import uvicorn
    mcp.settings.host, mcp.settings.port = args.host, args.port
    uvicorn.run(http_app(resolve_token()), host=args.host, port=args.port, log_level="info")


if __name__ == "__main__":
    main()
