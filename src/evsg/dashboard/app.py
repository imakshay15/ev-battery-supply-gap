"""Streamlit dashboard. Run:  streamlit run src/evsg/dashboard/app.py"""
from __future__ import annotations

import json

import pandas as pd
import streamlit as st

from evsg import config
from evsg.agent.playbook import answer
from evsg.mcp_server import tools
from evsg.mcp_server.store import GoldStore
from evsg.metrics.supply_gap import InputError

st.set_page_config(page_title="EV battery supply gap", layout="wide")


@st.cache_resource
def get_store() -> GoldStore:
    return GoldStore()


store = get_store()
st.title("EV battery supply-gap decision support")
st.caption("Sector: Indian electric two-wheeler manufacturing. Users: procurement and supply-chain teams.")

try:
    quality = tools.get_data_quality(store)["data"]
    store.table("gold_registrations_year")
except FileNotFoundError:
    st.error("No gold tables found. Run: python -m evsg.pipeline all")
    st.stop()

status = quality.get("summary", {}).get("status", "UNKNOWN")
as_of = store.meta().get("data_as_of", {})
(st.success if status == "PASS" else st.warning if status == "PASS_WITH_WARNINGS" else st.error)(
    f"Data validation: {status}. Imports run to {as_of.get('tradestat_last_month')}; "
    f"registrations cover {min(as_of.get('vahan_years', [0]))} to {max(as_of.get('vahan_years', [0]))}."
)

page = st.sidebar.radio("Page", ["Decision", "Product supply risk", "Disruptions, ports and weather", "Market demand",
                                 "Import dependency", "Data quality"])
st.sidebar.caption("Labels: REAL = validated public data. SYNTHETIC = generated demo data, not company records. "
                   "HEURISTIC = rule-based score, not a probability. NO DATA = unknown, never guessed.")


def has_table(name: str) -> bool:
    try:
        store.table(name)
        return True
    except FileNotFoundError:
        return False


def caveats(env: dict) -> None:
    with st.expander("What these numbers do not mean"):
        for c in env["provenance"]["caveats"]:
            st.write(f"- {c}")


if page == "Decision":
    st.subheader("Can we cover the next period of component demand?")
    st.warning("Stock, demand and shipment numbers are a scenario you type. They are not real OEM data. "
               "Only the import concentration comes from real data.")
    example = json.loads((config.CONFIG_DIR / "scenario_example.json").read_text())
    c1, c2, c3 = st.columns(3)
    component = c1.text_input("Component", example["component"])
    location = c1.text_input("Location", example["location"])
    horizon = c1.number_input("Horizon (days)", 1, 365, int(example["horizon_days"]))
    demand = c2.number_input("Forecast demand (units)", 0, 10_000_000, int(example["forecast_demand_units"]))
    on_hand = c2.number_input("On-hand stock (units)", 0, 10_000_000, int(example["on_hand_units"]))
    reserved = c2.number_input("Reserved stock (units)", 0, 10_000_000, int(example["reserved_units"]))
    safety = c3.number_input("Safety stock target (units)", 0, 10_000_000, int(example["safety_stock_units"]))
    ship_units = c3.number_input("In-transit units", 0, 10_000_000, int(example["in_transit"][0]["units"]))
    ship_eta = c3.number_input("In-transit arrives in (days)", 0, 365, int(example["in_transit"][0]["eta_days"]))
    lead = c1.number_input("Supplier lead time (days)", 0, 365, int(example["supplier_lead_time_days"]))
    delay = c2.number_input("Expected delay (days)", 0, 365, int(example["expected_delay_days"]))
    include_ss = c3.checkbox("Keep safety stock in the target", True)

    scenario = {"component": component, "location": location, "horizon_days": horizon,
                "forecast_demand_units": demand, "on_hand_units": on_hand, "reserved_units": reserved,
                "safety_stock_units": safety, "in_transit": [{"units": ship_units, "eta_days": ship_eta}],
                "supplier_lead_time_days": lead, "expected_delay_days": delay, "include_safety_stock": include_ss}
    try:
        result = answer(store, scenario)
    except (InputError, ValueError) as exc:
        st.error(f"Input problem: {exc}")
        st.stop()
    g = result["evidence"]["gap"]["data"]
    m1, m2, m3, m4 = st.columns(4)
    m1.metric("Supply gap (units)", f"{g['supply_gap_units']:,.0f}")
    m2.metric("Coverage (days)", "n/a" if g["coverage_days"] is None else f"{g['coverage_days']:.1f}")
    m3.metric("Risk score (heuristic)", "n/a" if g["risk"]["score"] is None else f"{g['risk']['score']:.2f}")
    ic = g.get("import_concentration")
    m4.metric("Top import origin share", "n/a" if not ic else f"{ic['top_share'] * 100:.1f}%")
    st.text(result["report"])
    st.caption(f"Number guard: {result['guard']['checked']} numbers checked, {len(result['guard']['unsupported'])} unsupported.")
    with st.expander("Evidence (raw tool outputs)"):
        st.json(result["evidence"])

elif page == "Product supply risk":
    if not has_table("gold_product_supply_risk"):
        st.info("Product tables are not built. Run: python -m evsg.pipeline all (without --public-only).")
        st.stop()
    st.subheader("Product supply risk by component and plant")
    st.warning("SYNTHETIC DEMO DATA: demand, stock, suppliers, orders and port status are generated, not real company records. "
             "Only the trade concentration (TradeStat) and, when loaded, weather and news are real.")
    overview = tools.list_products(store)["data"]["products"]
    risk = store.table("gold_product_supply_risk")
    cols = ["product_id", "product_name", "location", "demo_scenario", "forecast_demand_units", "usable_stock_units",
            "arriving_in_time_units", "supply_gap_units", "coverage_days", "gap_status", "risk_score", "risk_band", "data_quality"]
    st.dataframe(risk[cols].sort_values("product_id"), hide_index=True)
    pid = st.selectbox("Product", [p["product_id"] for p in overview])
    env = tools.get_supply_risk(store, pid)
    d = env["data"]
    st.caption(f"Data quality: {env['provenance']['data_quality'].upper()}. As of {d['as_of_date']}, horizon {d['horizon_days']} days. "
               f"Real inputs used: {d['real_inputs'] or 'none'}.")
    m1, m2, m3, m4 = st.columns(4)
    m1.metric("Supply gap (units)", "no data" if d["supply_gap_units"] is None else f"{d['supply_gap_units']:,.0f}")
    m2.metric("Coverage (days)", "no data" if d["coverage_days"] is None else f"{d['coverage_days']:.1f}")
    m3.metric("Risk score RS-2 (heuristic)", "n/a" if d["risk_score"] is None else f"{d['risk_score']:.2f}", d["risk_band"],
              delta_color="off")
    m4.metric("Expected port delay (days)", f"{d['expected_delay_days']:.0f}")
    c1, c2 = st.columns(2)
    c1.markdown("**Risk drivers**")
    for x in d["risk_drivers"]:
        c1.write(f"- {x}")
    c2.markdown("**Suggested actions (for a buyer to review)**")
    for x in d["suggested_actions_for_human_review"]:
        c2.write(f"- {x}")
    if d["risk_contributions"]:
        st.bar_chart(pd.Series(d["risk_contributions"], name="contribution to RS-2"))
    inv = tools.get_inventory_status(store, pid)
    if inv["provenance"]["data_quality"] != "no_data":
        st.markdown("**Inbound shipments**")
        st.dataframe(pd.DataFrame(inv["data"]["inbound_shipments"]), hide_index=True)
    alt = tools.get_alternative_supplier(store, pid)["data"]
    st.markdown(f"**Alternative suppliers** (on-time >= {alt['filters']['min_on_time_rate']:.0%}, "
                f"lead time <= {alt['filters']['max_lead_time_days']:g} days, spare capacity)")
    st.dataframe(pd.DataFrame(alt["alternatives"] + alt["rejected"]), hide_index=True)
    dem = tools.get_product_demand(store, pid)
    if dem["data"].get("forecast_demand_units") is not None:
        hist = store.table("gold_product_daily_demand")
        hist = hist[hist["product_id"] == pid].set_index("date")[["demand_units", "avg_28d"]].tail(180)
        st.markdown(f"**Demand (synthetic), last 180 days.** Forecast {dem['data']['forecast_demand_units']:,.0f} units "
                    f"over 30 days with {dem['data']['model']} (backtest WAPE {dem['data']['backtest_mean_wape']:.1%}).")
        st.line_chart(hist)
    caveats(env)

elif page == "Disruptions, ports and weather":
    if not has_table("gold_port_features"):
        st.info("Port and weather tables are not built. Run the full pipeline.")
        st.stop()
    st.subheader("Ports (synthetic status data)")
    st.dataframe(store.table("gold_port_features"), hide_index=True)
    st.subheader("Weather risk, next 7 days (rule WX-1)")
    wx = store.table("gold_weather_features")
    st.caption("Source per location is in the provenance column: real_public = Open-Meteo, synthetic_demo = generated.")
    st.dataframe(wx, hide_index=True)
    st.subheader("News-derived disruption events")
    env = tools.get_disruptions(store, None, 30)
    if env["provenance"]["data_quality"] == "no_data":
        st.warning("No news events are loaded, so no disruption signal exists. This is NOT the same as 'no disruption'.")
    else:
        st.caption(f"Events by provenance: {env['data']['provenance_counts']}. Score DS-1 is a heuristic, not a probability.")
        st.dataframe(pd.DataFrame(env["data"]["events"]), hide_index=True)
    if has_table("gold_disruption_features"):
        st.dataframe(store.table("gold_disruption_features"), hide_index=True)

elif page == "Market demand":
    env = tools.get_market_context(store)
    st.subheader("EV registrations by year (VAHAN, all EV types)")
    df = pd.DataFrame(env["data"]["registrations_by_year"])
    st.bar_chart(df.set_index("year")["registrations"])
    st.dataframe(df, hide_index=True)
    st.metric("Two-wheeler (non-transport) share of all EVs, 2020-2026",
              f"{env['data']['two_wheeler_non_transport_share_2020_2026'] * 100:.1f}%")
    caveats(env)
    year = st.selectbox("Year", sorted(df["year"], reverse=True))
    by = st.radio("Break down by", ["state", "maker"], horizontal=True)
    bd = tools.get_registration_breakdown(store, int(year), by, 10)
    top = pd.DataFrame(bd["data"]["top"])
    st.bar_chart(top.set_index(by)["registrations"])
    caveats(bd)

elif page == "Import dependency":
    env = tools.get_trade_dependency(store)
    d = env["data"]
    st.subheader("Battery import value by origin country (TradeStat)")
    c1, c2, c3 = st.columns(3)
    c1.metric(f"Top origin ({d['year']})", d["top_country"])
    c2.metric("Top origin share", f"{d['top_share'] * 100:.1f}%")
    c3.metric("HHI (0-10,000)", f"{d['hhi']:,.0f}")
    conc = pd.DataFrame(d["concentration_by_year"])
    st.line_chart(conc.set_index("year")["top_share"])
    st.dataframe(conc, hide_index=True)
    caveats(env)
    trend = tools.get_import_trend(store)
    st.subheader("Like-for-like growth and short forecast")
    st.dataframe(pd.DataFrame(trend["data"]["like_for_like"]), hide_index=True)
    fc = trend["data"]["forecast"]
    st.write(f"Forecast model chosen by backtest: **{fc['model']}** (last observed month {fc['last_observed_month']}).")
    st.dataframe(pd.DataFrame(fc["forecast"]), hide_index=True)
    st.write("Backtest error (WAPE, lower is better):")
    st.dataframe(pd.DataFrame(fc["backtest"]), hide_index=True)
    caveats(trend)

else:
    st.subheader("Freshness")
    meta = store.meta()
    fresh = {"Gold built at (UTC)": meta.get("built_at_utc"), "OEM data as of": meta.get("data_as_of", {}).get("oem_as_of"),
             "TradeStat last month": meta.get("data_as_of", {}).get("tradestat_last_month"),
             "TradeStat report date": meta.get("data_as_of", {}).get("tradestat_report_generated_on"),
             "VAHAN years": str(meta.get("data_as_of", {}).get("vahan_years"))}
    st.table(pd.DataFrame(fresh.items(), columns=["item", "value"]))
    landing = config.LAKE_DIR / "landing" / "metadata" / "manifests"
    if landing.exists():
        rows = []
        for f in sorted(landing.rglob("*.json")):
            m = json.loads(f.read_text())
            rows.append({"source": m.get("source"), "run_id": m.get("run_id"), "status": m.get("status"),
                         "retrieved_at_utc": m.get("retrieved_at_utc") or m.get("failed_at_utc"),
                         "records": m.get("record_count"), "provenance": m.get("provenance")})
        st.subheader("Ingestion runs seen by this host")
        st.dataframe(pd.DataFrame(rows).sort_values("retrieved_at_utc", ascending=False), hide_index=True)
    st.subheader("Validation checks")
    report = store.validation_report()
    if report is None:
        st.error("No validation report. Run: python -m evsg.pipeline all")
    else:
        st.write(report["summary"])
        checks = pd.DataFrame(report["checks"])[["id", "severity", "passed", "name", "expected", "actual", "detail"]]
        st.dataframe(checks, hide_index=True)
