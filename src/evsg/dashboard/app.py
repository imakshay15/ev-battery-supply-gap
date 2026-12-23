"""Streamlit dashboard. Run:  streamlit run src/evsg/dashboard/app.py
Visual system: evsg.dashboard.theme (design brief in docs/DESIGN.md)."""
from __future__ import annotations

import json

import pandas as pd
import streamlit as st

from evsg import config
from evsg.agent.playbook import answer
from evsg.dashboard import lake, theme
from evsg.mcp_server import tools
from evsg.mcp_server.store import GoldStore
from evsg.metrics.supply_gap import InputError

st.set_page_config(page_title="EV Supply-Gap", layout="wide", initial_sidebar_state="expanded")
theme.apply()
BLUE = theme.ACTION_BLUE

PAGES = {
    "Decision": ("Can we cover the next period of battery demand?",
                 "Type a scenario. The supply gap, coverage and a heuristic risk score are worked out from it, "
                 "with import concentration taken from real TradeStat data."),
    "Product supply risk": ("Supply risk, product by product.",
                            "Gap, coverage and the RS-2 risk score for each component and plant, with the drivers behind it."),
    "Disruptions, ports and weather": ("What could slow the next shipment.",
                                       "Port status, a seven-day weather rule and news-derived disruption events."),
    "Market demand": ("Where the demand comes from.", "EV registrations across India from VAHAN, by year, state and maker."),
    "Import dependency": ("How concentrated battery imports are.",
                          "Import value by origin country from TradeStat: top-origin share, HHI and a short forecast."),
    "Trade data lake": ("Sixty million rows of trade, one query away.",
                        "UN_TRADE on AWS: Eurostat Comext, UN Comtrade, government and synthetic OEM tables in S3, "
                        "queried live with Athena."),
    "Data quality": ("Every number, checked.", "Freshness, ingestion runs and the validation checks behind the dashboard."),
}


@st.cache_resource
def get_store() -> GoldStore:
    return GoldStore()


store = get_store()
theme.brand("EV Supply-Gap")
page = st.sidebar.radio("Page", list(PAGES), label_visibility="collapsed")
st.sidebar.caption("REAL = validated public data. SYNTHETIC = generated demo data, not company records. "
                   "HEURISTIC = rule-based score, not a probability. NO DATA = unknown, never guessed.")

try:
    quality = tools.get_data_quality(store)["data"]
    store.table("gold_registrations_year")
except FileNotFoundError:
    st.error("No gold tables found. Run: python -m evsg.pipeline all")
    st.stop()

status = quality.get("summary", {}).get("status", "UNKNOWN")
as_of = store.meta().get("data_as_of", {})
years = as_of.get("vahan_years", [0]) or [0]
title, lead = PAGES[page]
theme.hero("EV battery supply-gap · Indian electric two-wheelers", title, lead, [
    ("Validation", status.replace("_", " ").title(), "blue" if status == "PASS" else ""),
    ("Imports to", as_of.get("tradestat_last_month")),
    ("Registrations", f"{min(years)}–{max(years)}"),
])
if status not in ("PASS", "PASS_WITH_WARNINGS"):
    st.error(f"Data validation: {status}. See Data quality.")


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
    st.warning("SCENARIO: stock, demand and shipment numbers are a scenario you type. They are not real OEM data. "
               "Only the import concentration comes from real data.")
    example = json.loads((config.CONFIG_DIR / "scenario_example.json").read_text())
    with st.container(border=True):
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
        lead_time = c1.number_input("Supplier lead time (days)", 0, 365, int(example["supplier_lead_time_days"]))
        delay = c2.number_input("Expected delay (days)", 0, 365, int(example["expected_delay_days"]))
        include_ss = c3.checkbox("Keep safety stock in the target", True)

    scenario = {"component": component, "location": location, "horizon_days": horizon,
                "forecast_demand_units": demand, "on_hand_units": on_hand, "reserved_units": reserved,
                "safety_stock_units": safety, "in_transit": [{"units": ship_units, "eta_days": ship_eta}],
                "supplier_lead_time_days": lead_time, "expected_delay_days": delay, "include_safety_stock": include_ss}
    try:
        result = answer(store, scenario)
    except (InputError, ValueError) as exc:
        st.error(f"Input problem: {exc}")
        st.stop()
    g = result["evidence"]["gap"]["data"]
    theme.section("The answer", f"For {component} in {location} over the next {horizon} days.")
    m1, m2, m3, m4 = st.columns(4)
    m1.metric("Supply gap (units)", f"{g['supply_gap_units']:,.0f}")
    m2.metric("Coverage (days)", "n/a" if g["coverage_days"] is None else f"{g['coverage_days']:.1f}")
    m3.metric("Risk score (heuristic)", "n/a" if g["risk"]["score"] is None else f"{g['risk']['score']:.2f}")
    ic = g.get("import_concentration")
    m4.metric("Top import origin share", "n/a" if not ic else f"{ic['top_share'] * 100:.1f}%")
    theme.section("The report", "Plain-language summary. Every number in it is checked against the evidence.")
    st.text(result["report"])
    st.caption(f"Number guard: {result['guard']['checked']} numbers checked, {len(result['guard']['unsupported'])} unsupported.")
    with st.expander("Evidence (raw tool outputs)"):
        st.json(result["evidence"])

elif page == "Product supply risk":
    if not has_table("gold_product_supply_risk"):
        st.info("Product tables are not built. Run: python -m evsg.pipeline all (without --public-only).")
        st.stop()
    st.warning("SYNTHETIC DEMO DATA: demand, stock, suppliers, orders and port status are generated, not real company records. "
               "Only the trade concentration (TradeStat) and, when loaded, weather and news are real.")
    overview = tools.list_products(store)["data"]["products"]
    risk = store.table("gold_product_supply_risk")
    cols = ["product_id", "product_name", "location", "demo_scenario", "forecast_demand_units", "usable_stock_units",
            "arriving_in_time_units", "supply_gap_units", "coverage_days", "gap_status", "risk_score", "risk_band", "data_quality"]
    theme.section("All products", "Sorted by product. Risk score RS-2 is a heuristic, not a probability.")
    st.dataframe(risk[cols].sort_values("product_id"), hide_index=True)
    theme.section("One product, in detail")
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
    with c1.container(border=True):
        st.markdown("**Risk drivers**")
        for x in d["risk_drivers"]:
            st.write(f"- {x}")
    with c2.container(border=True):
        st.markdown("**Suggested actions (for a buyer to review)**")
        for x in d["suggested_actions_for_human_review"]:
            st.write(f"- {x}")
    if d["risk_contributions"]:
        st.bar_chart(pd.Series(d["risk_contributions"], name="contribution to RS-2"), color=BLUE)
    inv = tools.get_inventory_status(store, pid)
    if inv["provenance"]["data_quality"] != "no_data":
        theme.section("Inbound shipments")
        st.dataframe(pd.DataFrame(inv["data"]["inbound_shipments"]), hide_index=True)
    alt = tools.get_alternative_supplier(store, pid)["data"]
    theme.section("Alternative suppliers", f"On-time at least {alt['filters']['min_on_time_rate']:.0%}, lead time at most "
                  f"{alt['filters']['max_lead_time_days']:g} days, with spare capacity.")
    st.dataframe(pd.DataFrame(alt["alternatives"] + alt["rejected"]), hide_index=True)
    dem = tools.get_product_demand(store, pid)
    if dem["data"].get("forecast_demand_units") is not None:
        hist = store.table("gold_product_daily_demand")
        hist = hist[hist["product_id"] == pid].set_index("date")[["demand_units", "avg_28d"]].tail(180)
        theme.section("Demand (synthetic), last 180 days",
                      f"Forecast {dem['data']['forecast_demand_units']:,.0f} units over 30 days with {dem['data']['model']} "
                      f"(backtest WAPE {dem['data']['backtest_mean_wape']:.1%}).")
        st.line_chart(hist, color=[BLUE, "#86868b"])
    caveats(env)

elif page == "Disruptions, ports and weather":
    if not has_table("gold_port_features"):
        st.info("Port and weather tables are not built. Run the full pipeline.")
        st.stop()
    theme.section("Ports", "Synthetic status data.")
    st.dataframe(store.table("gold_port_features"), hide_index=True)
    theme.section("Weather risk, next 7 days", "Rule WX-1. Source per location is in the provenance column: "
                  "real_public = Open-Meteo, synthetic_demo = generated.")
    st.dataframe(store.table("gold_weather_features"), hide_index=True)
    theme.section("News-derived disruption events",
                  "Headlines become events only when a rule matches (strike, port congestion, flood, cyclone, government "
                  "restriction, protest, logistics disruption); they count for a place only when the headline names it.")
    env = tools.get_disruptions(store, None, 30)
    feat = store.table("gold_disruption_features") if has_table("gold_disruption_features") else None
    news_loaded = feat is not None and (feat["data_quality"] != "no_data").any()
    if env["provenance"]["data_quality"] == "no_data" and news_loaded:
        checked = int(feat["headlines_checked"].max()) if "headlines_checked" in feat.columns else None
        window = f"{feat['lookback_days'].iloc[0]} days to {feat['as_of_date'].iloc[0]}" if "lookback_days" in feat.columns else "the window"
        st.info(f"News is loaded: {checked if checked is not None else 'the'} headlines in the last {window} were checked, "
                "and none matched a disruption rule. The zeros below are real counts, not missing data.")
    elif env["provenance"]["data_quality"] == "no_data":
        st.warning("No news is loaded, so no disruption signal exists. This is NOT the same as 'no disruption'.")
    else:
        st.caption(f"Events by provenance: {env['data']['provenance_counts']}. Score DS-1 is a heuristic, not a probability.")
        st.dataframe(pd.DataFrame(env["data"]["events"]), hide_index=True)
    if has_table("gold_disruption_features"):
        st.dataframe(store.table("gold_disruption_features"), hide_index=True)

elif page == "Market demand":
    env = tools.get_market_context(store)
    df = pd.DataFrame(env["data"]["registrations_by_year"])
    latest = df.sort_values("year").iloc[-1]
    m1, m2, m3 = st.columns(3)
    m1.metric(f"EV registrations, {int(latest['year'])}", f"{latest['registrations']:,.0f}")
    m2.metric("Years covered", f"{df['year'].min()}–{df['year'].max()}")
    m3.metric("Two-wheeler (non-transport) share of all EVs, 2020-2026",
              f"{env['data']['two_wheeler_non_transport_share_2020_2026'] * 100:.1f}%")
    theme.section("EV registrations by year", "VAHAN, all EV types.")
    st.bar_chart(df.assign(year=df["year"].astype(str)).set_index("year")["registrations"], color=BLUE)
    with st.expander("The numbers"):
        st.dataframe(df, hide_index=True)
    caveats(env)
    theme.section("Top ten, by state or maker")
    c1, c2 = st.columns([1, 3])
    year = c1.selectbox("Year", sorted(df["year"], reverse=True))
    by = c2.radio("Break down by", ["state", "maker"], horizontal=True)
    bd = tools.get_registration_breakdown(store, int(year), by, 10)
    top = pd.DataFrame(bd["data"]["top"])
    st.bar_chart(top, x=by, y="registrations", color=BLUE, horizontal=True, sort="-registrations", height=380, x_label="")
    caveats(bd)

elif page == "Import dependency":
    env = tools.get_trade_dependency(store)
    d = env["data"]
    c1, c2, c3 = st.columns(3)
    c1.metric(f"Top origin ({d['year']})", d["top_country"])
    c2.metric("Top origin share", f"{d['top_share'] * 100:.1f}%")
    c3.metric("HHI (0-10,000)", f"{d['hhi']:,.0f}")
    theme.section("Top-origin share by year", "Battery import value by origin country (TradeStat).")
    conc = pd.DataFrame(d["concentration_by_year"])
    st.line_chart(conc.assign(year=conc["year"].astype(str)).set_index("year")["top_share"], color=BLUE)
    with st.expander("The numbers"):
        st.dataframe(conc, hide_index=True)
    caveats(env)
    trend = tools.get_import_trend(store)
    fc = trend["data"]["forecast"]
    theme.section("Like-for-like growth and a short forecast",
                  f"Model chosen by backtest: {fc['model']}. Last observed month {fc['last_observed_month']}.")
    st.dataframe(pd.DataFrame(trend["data"]["like_for_like"]), hide_index=True)
    c1, c2 = st.columns(2)
    with c1.container(border=True):
        st.markdown("**Forecast**")
        st.dataframe(pd.DataFrame(fc["forecast"]), hide_index=True)
    with c2.container(border=True):
        st.markdown("**Backtest error (WAPE, lower is better)**")
        st.dataframe(pd.DataFrame(fc["backtest"]), hide_index=True)
    caveats(trend)

elif page == "Trade data lake":
    if not lake.available():
        st.info("The trade data lake is read live from S3 and Athena, so this page works on the AWS host "
                "(open the dashboard through the SSM tunnel). Nothing is shown here rather than guessing.")
        st.stop()
    db = lake.database()
    report = lake.s3_json("metadata/untrade/latest.json") or {}
    comext = lake.s3_json("metadata/untrade/comext/last_run.json") or {}
    sizes = lake.storage()
    tables = report.get("tables", {})
    rows_untrade = sum(t["rows"] for t in tables.values())
    comext_rows = (comext.get("added") or {}).get("rows", 0)
    gb = sum(s["bytes"] for s in sizes.values()) / 1e9
    m1, m2, m3, m4 = st.columns(4)
    m1.metric("Rows in the lake", f"{(rows_untrade + comext_rows) / 1e6:,.1f} M")
    m2.metric("Data in S3", f"{gb:,.2f} GB")
    m3.metric("Tables in Athena", f"{len(tables) + (1 if comext_rows else 0)}")
    m4.metric("Eurostat months", f"{len(comext.get('periods', []))}")
    theme.chips([("Database", db), ("Bronze", f"{sizes['bronze/untrade/']['bytes'] / 1e9:.2f} GB"),
                 ("Silver", f"{sizes['silver/untrade/']['bytes'] / 1e9:.2f} GB"),
                 ("Last UN_TRADE run", report.get("run_id", "none"))])
    try:
        theme.section("EU imports, month by month", "Eurostat Comext, every product and partner: value of imports "
                      "reported by EU member states (flow 1). Intra-EU trade is included.", "PUBLIC DATA")
        monthly, mb1 = lake.query(f"SELECT period, count(*) AS rows, round(sum(value_eur) / 1e9, 1) AS imports_billion_eur "
                                  f"FROM {db}.comext_trade WHERE flow = '1' GROUP BY 1 ORDER BY 1")
        monthly["period"] = monthly["period"].astype(str)
        st.bar_chart(monthly, x="period", y="imports_billion_eur", color=BLUE, x_label="", y_label="imports, billion EUR")
        st.caption(f"Athena scanned {mb1:,.0f} MB.")
        theme.section("Lithium-ion batteries: where the EU buys them",
                      "CN 8507 60, imports by partner, all twelve months together.", "PUBLIC DATA")
        batt, mb2 = lake.query(f"SELECT partner, round(sum(value_eur) / 1e6, 0) AS imports_million_eur, "
                               f"round(sum(quantity_kg) / 1e6, 1) AS kilotonnes FROM {db}.comext_trade "
                               f"WHERE product_hs6 = '850760' AND flow = '1' GROUP BY 1 ORDER BY 2 DESC LIMIT 12")
        c1, c2 = st.columns([3, 2])
        c1.bar_chart(batt, x="partner", y="imports_million_eur", color=BLUE, horizontal=True, sort="-imports_million_eur",
                     height=380, x_label="", y_label="imports, million EUR")
        c2.dataframe(batt, hide_index=True)
        st.caption(f"Partner codes are Eurostat geo codes (CN = China, EU member states appear for intra-EU trade). "
                   f"Athena scanned {mb2:,.0f} MB.")
        theme.section("Procurement stream, by origin", "300,000 vendor shipments streamed through Kafka into S3.",
                      "SYNTHETIC DATA")
        st.warning("SYNTHETIC DATA: the procurement benchmark is generated (synthetic_record_flag = TRUE), not real company records.")
        proc, mb3 = lake.query(f"SELECT origin_country, count(*) AS shipments, round(avg(transit_days), 1) AS avg_transit_days, "
                               f"round(sum(invoice_value_usd) / 1e6, 1) AS invoice_million_usd FROM {db}.procurement_shipments "
                               f"GROUP BY 1 ORDER BY 4 DESC LIMIT 12")
        c1, c2 = st.columns([3, 2])
        c1.bar_chart(proc, x="origin_country", y="invoice_million_usd", color="#86868b", horizontal=True,
                     sort="-invoice_million_usd", height=380, x_label="", y_label="invoice value, million USD")
        c2.dataframe(proc, hide_index=True)
        st.caption(f"Athena scanned {mb3:,.1f} MB.")
    except Exception as exc:  # noqa: BLE001
        st.warning(f"Athena query not available right now ({type(exc).__name__}: {exc}).")
    theme.section("Every table in the lake", "Origin labels come from the run report; synthetic tables are not company data.")
    tl = [{"table": k, "rows": v["rows"], "origin": v["origin"]} for k, v in sorted(tables.items())]
    if comext_rows:
        tl.append({"table": "comext_trade", "rows": comext_rows, "origin": "public: Eurostat Comext (monthly bulk files)"})
    st.dataframe(pd.DataFrame(tl).sort_values("rows", ascending=False), hide_index=True)

else:
    meta = store.meta()
    fresh = {"Gold built at (UTC)": meta.get("built_at_utc"), "OEM data as of": meta.get("data_as_of", {}).get("oem_as_of"),
             "TradeStat last month": meta.get("data_as_of", {}).get("tradestat_last_month"),
             "TradeStat report date": meta.get("data_as_of", {}).get("tradestat_report_generated_on"),
             "VAHAN years": str(meta.get("data_as_of", {}).get("vahan_years"))}
    theme.section("Freshness")
    st.table(pd.DataFrame(fresh.items(), columns=["item", "value"]))
    landing = config.LAKE_DIR / "landing" / "metadata" / "manifests"
    if landing.exists():
        rows = []
        for f in sorted(landing.rglob("*.json")):
            m = json.loads(f.read_text())
            rows.append({"source": m.get("source"), "run_id": m.get("run_id"), "status": m.get("status"),
                         "retrieved_at_utc": m.get("retrieved_at_utc") or m.get("failed_at_utc"),
                         "records": m.get("record_count"), "provenance": m.get("provenance")})
        theme.section("Ingestion runs seen by this host")
        st.dataframe(pd.DataFrame(rows).sort_values("retrieved_at_utc", ascending=False), hide_index=True)
    theme.section("Validation checks")
    report = store.validation_report()
    if report is None:
        st.error("No validation report. Run: python -m evsg.pipeline all")
    else:
        s = report["summary"]
        if isinstance(s, dict) and {"checks", "passed"} <= set(s):
            m1, m2, m3, m4 = st.columns(4)
            m1.metric("Status", str(s.get("status", "")).replace("_", " ").title())
            m2.metric("Checks passed", f"{s['passed']} of {s['checks']}")
            m3.metric("Warnings", f"{s.get('warnings', 0)}")
            m4.metric("Errors", f"{s.get('errors', 0)}")
        else:
            st.write(s)
        checks = pd.DataFrame(report["checks"])[["id", "severity", "passed", "name", "expected", "actual", "detail"]]
        st.dataframe(checks, hide_index=True)
