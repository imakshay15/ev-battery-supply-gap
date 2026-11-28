"""Product-level MCP tools on the Gold tables built from synthetic OEM data, the HTTP auth layer and the number guard."""
import asyncio
import json

import pytest

from evsg.agent.guard import check_numbers
from evsg.mcp_server import server, tools


def test_list_products_and_labels(store):
    r = tools.list_products(store)
    assert {p["product_id"] for p in r["data"]["products"]} == {"BMS001", "BAT001", "MCU001", "MTR001", "CEL001", "CHG001"}
    assert r["provenance"]["data_quality"] == "synthetic_demo" and "SYNTHETIC" in r["provenance"]["caveats"][0]


def test_product_demand_tool(store):
    r = tools.get_product_demand(store, "bms001", "Pune", 30)
    d = r["data"]
    assert d["product_id"] == "BMS001" and d["forecast_demand_units"] > 0 and d["model"] == d["backtest"][0]["model"]
    assert r["provenance"]["formula_id"] == "FD-1" and any("not the TradeStat import-value" in c for c in r["provenance"]["caveats"])
    half = tools.get_product_demand(store, "BMS001", None, 15)["data"]
    assert half["forecast_demand_units"] == round(d["daily_rate_units"] * 15) and "daily_rate x 15" in half["calculation"]
    with pytest.raises(ValueError):
        tools.get_product_demand(store, "BMS001", None, 0)
    with pytest.raises(ValueError):
        tools.get_product_demand(store, "BMS001; DROP TABLE", None, 30)
    assert tools.get_product_demand(store, "ZZZ999")["provenance"]["data_quality"] == "no_data"


def test_inventory_tool_and_missing_data(store):
    r = tools.get_inventory_status(store, "BMS001")
    assert r["data"]["usable_units"] == 7500 and r["data"]["in_transit_units"] == 5000
    assert r["data"]["inbound_shipments"][0]["destination_port"] == "JNPT"
    miss = tools.get_inventory_status(store, "CHG001")
    assert miss["provenance"]["data_quality"] == "no_data" and miss["data"]["inventory"] is None
    assert "NOT assumed to be zero" in miss["provenance"]["caveats"][0]


def test_port_tool(store):
    r = tools.get_port_status(store, "Nhava Sheva")
    assert r["data"]["port"] == "JNPT" and r["data"]["expected_delay_days_for_inbound"] >= 1
    assert tools.get_port_status(store, "Kolkata")["provenance"]["data_quality"] == "no_data"


def test_supply_risk_tool_matches_gold_and_is_labelled_heuristic(store):
    r = tools.get_supply_risk(store, "CEL001")
    d = r["data"]
    assert d["gap_status"] == "gap" and d["risk_band"] in ("High", "Medium") and d["risk_drivers"]
    assert sum(d["risk_contributions"].values()) == pytest.approx(d["risk_score"], abs=1e-3)
    assert any("NOT a probability" in c for c in r["provenance"]["caveats"])
    assert r["provenance"]["formula_id"] == "SG-1+RS-2"
    assert tools.get_supply_risk(store, "CHG001")["provenance"]["data_quality"] == "no_data"
    with pytest.raises(ValueError):
        tools.get_supply_risk(store, "XYZ999")


def test_product_gap_tool_reproduces_gold_and_supports_what_if(store):
    gold = tools.get_supply_risk(store, "BMS001")["data"]["supply_gap_units"]
    base = tools.calculate_product_supply_gap(store, "BMS001")
    assert base["data"]["supply_gap_units"] == pytest.approx(gold) and base["provenance"]["data_quality"] == "synthetic_demo"
    more = tools.calculate_product_supply_gap(store, "BMS001", scenario_inputs={"on_hand_units": 30000})
    assert more["data"]["supply_gap_units"] == 0 and more["provenance"]["data_quality"] == "user_supplied_scenario"
    assert more["data"]["input_sources"]["on_hand_units"] == "scenario_input"
    late = tools.calculate_product_supply_gap(store, "BMS001", scenario_inputs={"expected_delay_days": 25})
    assert late["data"]["terms"]["arriving_too_late_units"] == 5000
    with pytest.raises(ValueError, match="Unknown scenario_inputs"):
        tools.calculate_product_supply_gap(store, "BMS001", scenario_inputs={"price": 1})
    nd = tools.calculate_product_supply_gap(store, "CHG001")
    assert nd["provenance"]["data_quality"] == "no_data" and "on_hand_units" in nd["data"]["missing_inputs"]
    filled = tools.calculate_product_supply_gap(store, "CHG001", scenario_inputs={"on_hand_units": 100, "reserved_units": 0,
                                                                                  "safety_stock_units": 0})
    assert filled["data"]["supply_gap_units"] > 0 and filled["provenance"]["data_quality"] == "user_supplied_scenario"


def test_alternative_supplier_tool(store):
    r = tools.get_alternative_supplier(store, "BMS001")
    d = r["data"]
    assert d["current_supplier"]["supplier_id"] == "SUP001"
    ids = [a["supplier_id"] for a in d["alternatives"]] + [x["supplier_id"] for x in d["rejected"]]
    assert sorted(ids) == ["SUP002", "SUP003"]
    for a in d["alternatives"]:
        assert a["on_time_rate"] >= d["filters"]["min_on_time_rate"] and a["spare_monthly_capacity_units"] > 0
        assert a["different_country_from_current"] is True
    strict = tools.get_alternative_supplier(store, "BMS001", min_on_time_rate=0.99)["data"]
    assert strict["alternatives"] == [] and all(x["rejected_because"] for x in strict["rejected"])
    with pytest.raises(ValueError):
        tools.get_alternative_supplier(store, "BMS001", "SUP999")


def test_trade_tool_says_when_a_product_is_not_covered(store):
    bat = tools.get_trade_dependency(store, product_id="BAT001")
    assert bat["data"]["product_mapping"]["trade_data_source"]
    bms = tools.get_trade_dependency(store, product_id="BMS001")
    assert any("do NOT describe this product" in c for c in bms["provenance"]["caveats"])


def test_disruption_tool_merges_gold_events_and_reports_provenance(tmp_path, pipeline_run):
    import pandas as pd
    from datetime import datetime, timezone
    from evsg.mcp_server.store import GoldStore
    gold = tmp_path / "gold"
    import shutil
    shutil.copytree(pipeline_run["gold"], gold)
    ev = pd.DataFrame([{"event_id": "e1", "published_at": pd.Timestamp("2026-11-25T08:00:00Z"), "headline": "Strike in Pune",
                        "event_type": "Transport Strike", "severity": "High", "duration_days": 3, "source": "gdelt:x",
                        "url": "https://x", "provenance": "real_public", "location": "Pune"}])
    shutil.rmtree(gold / "gold_disruption_events")
    (gold / "gold_disruption_events").mkdir()
    ev.to_parquet(gold / "gold_disruption_events" / "part-0.parquet")
    events_dir = tmp_path / "events"
    events_dir.mkdir()
    (events_dir / "a.jsonl").write_text(json.dumps({"event_id": "e1", "published_at": "2026-11-25T08:00:00Z", "location": "Pune",
                                                    "severity": "High", "event_type": "Transport Strike"}) + "\n")
    st = GoldStore(gold, pipeline_run["out"], events_dir)
    r = tools.get_disruptions(st, "Pune", 30, datetime(2026, 11, 28, tzinfo=timezone.utc))
    assert r["data"]["event_count"] == 1                     # same event in both sources counted once
    assert r["provenance"]["data_quality"] == "heuristic"
    with pytest.raises(ValueError):
        tools.get_disruptions(st, "Pune", 400)


def test_mcp_server_lists_the_product_tools_and_they_are_read_only():
    names = sorted(t.name for t in asyncio.run(server.mcp.list_tools()))
    assert names == sorted(tools.TOOL_FUNCTIONS)
    for required in ("get_product_demand", "get_inventory_status", "get_trade_dependency", "get_local_disruptions",
                     "get_port_status", "calculate_product_supply_gap", "get_supply_risk", "get_alternative_supplier"):
        assert required in names
    assert not any(w in n for n in names for w in ("send", "create", "delete", "write", "update", "email", "order", "set_"))


def test_mcp_call_of_a_product_tool(monkeypatch, store):
    monkeypatch.setattr(server, "default_store", lambda: store)
    text = str(asyncio.run(server.mcp.call_tool("get_supply_risk", {"product_id": "BMS001"})))
    assert "synthetic_demo" in text and "risk_drivers" in text


# ----------------------------------------------------------------------- HTTP transport auth
def test_http_transport_rejects_missing_or_wrong_token(monkeypatch, store):
    from starlette.testclient import TestClient
    monkeypatch.setattr(server, "default_store", lambda: store)
    token = "t" * 32
    with pytest.raises(ValueError):
        server.http_app("short")
    server.mcp._session_manager = None
    # base_url: FastMCP's DNS-rebinding protection only accepts localhost Host headers (what an SSM
    # port-forward client sends). Any other Host header is answered with 421 even with a valid token.
    with TestClient(server.http_app(token), base_url="http://localhost:8765") as client:
        init = {"jsonrpc": "2.0", "id": 1, "method": "initialize",
                "params": {"protocolVersion": "2025-03-26", "capabilities": {}, "clientInfo": {"name": "t", "version": "1"}}}
        hdr = {"Accept": "application/json, text/event-stream", "Content-Type": "application/json"}
        assert client.post("/mcp", json=init, headers=hdr).status_code == 401
        assert client.post("/mcp", json=init, headers={**hdr, "Authorization": "Bearer wrong"}).status_code == 401
        ok = client.post("/mcp", json=init, headers={**hdr, "Authorization": f"Bearer {token}"})
        assert ok.status_code == 200 and "ev-supply-gap" in ok.text
    server.mcp._session_manager = None      # a session manager runs once per process; tests start a second app
    with TestClient(server.http_app(token), base_url="http://evil.example:8765") as client:
        assert client.post("/mcp", json=init, headers={**hdr, "Authorization": f"Bearer {token}"}).status_code == 421


# ----------------------------------------------------------------------- number guard on product answers
def test_guard_accepts_tool_numbers_and_rejects_the_plan_pdf_figure(store):
    risk = tools.get_supply_risk(store, "BMS001")
    inv = tools.get_inventory_status(store, "BMS001")
    gap = risk["data"]["supply_gap_units"]
    good = f"BMS001 at Pune has a supply gap of {gap:,.0f} units with {inv['data']['usable_units']:,.0f} usable units."
    assert check_numbers(good, [risk, inv]).ok
    bad = "BMS001 faces an expected shortage of 5,500 units and a 72% disruption probability."
    r = check_numbers(bad, [risk, inv])
    assert not r.ok and "5,500" in r.unsupported and "72%" in r.unsupported
