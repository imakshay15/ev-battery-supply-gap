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

page = st.sidebar.radio("Page", ["Decision", "Market demand", "Import dependency", "Data quality"])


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
    st.subheader("Validation checks")
    report = store.validation_report()
    if report is None:
        st.error("No validation report. Run: python -m evsg.pipeline all")
    else:
        st.write(report["summary"])
        checks = pd.DataFrame(report["checks"])[["id", "severity", "passed", "name", "expected", "actual", "detail"]]
        st.dataframe(checks, hide_index=True)
