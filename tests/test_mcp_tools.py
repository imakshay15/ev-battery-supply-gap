import asyncio
import json
from datetime import datetime, timezone

import pytest

import reference as ref
from evsg.mcp_server import server, tools
from evsg.mcp_server.store import GoldStore
from evsg.metrics.supply_gap import InputError


def test_market_context_matches_reference(store):
    env = tools.get_market_context(store)
    by_year = {r["year"]: r["registrations"] for r in env["data"]["registrations_by_year"]}
    assert by_year == {y: r["total"] for y, r in ref.vahan().items()}
    assert env["provenance"]["data_quality"] == "real_verified"
    assert env["provenance"]["sources"] == ["VAHAN"]
    assert any("incomplete" in c for c in env["provenance"]["caveats"])
    assert tools.get_market_context(store, 2025)["data"]["registrations_by_year"][0]["registrations"] == 2_465_375
    with pytest.raises(ValueError):
        tools.get_market_context(store, 1999)


def test_two_wheeler_share_matches_the_category_table(store):
    share = tools.get_market_context(store)["data"]["two_wheeler_non_transport_share_2020_2026"]
    assert share == pytest.approx(6_183_077 / 10_840_647)


def test_breakdown_top_state_and_validation(store):
    top = tools.get_registration_breakdown(store, 2026, "state", 3)["data"]["top"]
    assert top[0]["state"] == "Uttar Pradesh" and top[0]["registrations"] == ref.vahan()[2026]["by_state"]["Uttar Pradesh"]
    assert len(top) == 3
    with pytest.raises(ValueError):
        tools.get_registration_breakdown(store, 2026, "city")
    with pytest.raises(ValueError):
        tools.get_registration_breakdown(store, 2026, "state", 0)
    maker = tools.get_registration_breakdown(store, 2026, "maker", 1)
    assert maker["provenance"]["caveats"]


def test_trade_dependency_matches_reference_and_flags_partial_year(store):
    exp = ref.concentration(ref.tradestat())
    d = tools.get_trade_dependency(store)
    assert d["data"]["year"] == 2026 and d["data"]["top_country"] == exp.loc[2026, "top_country"]
    assert d["data"]["top_share"] == pytest.approx(exp.loc[2026, "top_share"])
    assert any("only 9 months" in c for c in d["provenance"]["caveats"])
    assert not any("only" in c and "months" in c for c in tools.get_trade_dependency(store, 2025)["provenance"]["caveats"])
    shares = [c["share"] for c in tools.get_trade_dependency(store, 2025, top_n=13)["data"]["top_countries"]]
    assert sum(shares) == pytest.approx(1.0)
    with pytest.raises(ValueError):
        tools.get_trade_dependency(store, 1990)


def test_import_trend_has_forecast_and_backtest(store):
    d = tools.get_import_trend(store, 3)["data"]
    assert [f["month"] for f in d["forecast"]["forecast"]] == ["2026-10", "2026-11", "2026-12"]
    assert {b["model"] for b in d["forecast"]["backtest"]} == {"seasonal_naive", "seasonal_drift", "holt_winters"}
    assert all(f["value"] > 0 for f in d["forecast"]["forecast"])
    with pytest.raises(ValueError):
        tools.get_import_trend(store, 12)


def test_disruptions_with_no_events_says_no_data(store):
    r = tools.get_disruptions(store, "Pune")
    assert r["provenance"]["data_quality"] == "no_data" and r["data"]["disruption_score"] is None


def test_disruptions_filter_by_location_and_lookback(tmp_path, pipeline_run):
    ev = tmp_path / "ev"
    ev.mkdir()
    rows = [
        {"event_id": "a", "published_at": "2026-11-20T00:00:00Z", "event_type": "Transport Strike", "location": "Pune", "severity": "High"},
        {"event_id": "b", "published_at": "2026-11-25T00:00:00Z", "event_type": "Flood", "location": "Chennai", "severity": "Medium"},
        {"event_id": "c", "published_at": "2026-09-01T00:00:00Z", "event_type": "Protest", "location": "Pune", "severity": "Low"},
    ]
    (ev / "e.jsonl").write_text("\n".join(json.dumps(r) for r in rows))
    st = GoldStore(pipeline_run["gold"], pipeline_run["out"], ev)
    today = datetime(2026, 11, 27, tzinfo=timezone.utc)
    pune = tools.get_disruptions(st, "pune", 30, today)["data"]
    assert pune["event_count"] == 1 and pune["high_severity_count"] == 1
    assert pune["disruption_score"] == pytest.approx(1 / 3)
    assert tools.get_disruptions(st, None, 30, today)["data"]["event_count"] == 2
    assert tools.get_disruptions(st, None, 120, today)["data"]["event_count"] == 3


def test_supply_gap_tool_is_marked_as_scenario_and_uses_real_concentration(store):
    r = tools.calculate_supply_gap(store, "battery_pack", 30, 20000, 8000, 0, 6000, [{"units": 5000, "eta_days": 10}], 18, 0, "Pune")
    assert r["provenance"]["data_quality"] == "user_supplied_scenario"
    assert r["data"]["supply_gap_units"] == 13000
    assert r["data"]["import_concentration"]["top_country"] == "CHINA P RP" and r["data"]["import_concentration"]["high"] is True
    assert "disruption" in r["data"]["risk"]["missing_inputs"]  # no events loaded: the score says so instead of guessing
    with pytest.raises(InputError):
        tools.calculate_supply_gap(store, "battery_pack", 30, 100, 10, reserved_units=50)


def test_data_quality_tool_reports_the_two_known_warnings(store):
    d = tools.get_data_quality(store)["data"]
    assert d["summary"]["status"] == "PASS_WITH_WARNINGS"
    assert {c["id"] for c in d["failed_checks"]} == {"V10", "V11"}


def test_mcp_server_exposes_only_read_tools():
    names = [t.name for t in asyncio.run(server.mcp.list_tools())]
    assert sorted(names) == sorted(tools.TOOL_FUNCTIONS)
    assert not any(w in n for n in names for w in ("send", "create", "delete", "write", "update", "email"))


def test_mcp_call_returns_provenance(monkeypatch, store):
    monkeypatch.setattr(server, "default_store", lambda: store)
    result = asyncio.run(server.mcp.call_tool("get_market_context", {"year": 2025}))
    text = str(result)
    assert "2465375" in text and "provenance" in text and "real_verified" in text
