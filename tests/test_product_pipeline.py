"""Jobs 01-08 on the synthetic OEM data: scenarios, formula consistency, quarantine and live-source merging."""
import json
import math
import shutil
from datetime import date
from pathlib import Path

import pandas as pd
import pytest

from conftest import ROOT
from evsg.metrics.supply_gap import (SupplyPosition, Shipment, calculate_supply_gap, expected_delay_days,
                                     port_delay_score, product_risk_score, risk_band, weather_severity)

SYN = ROOT / "data" / "synthetic"
FIX = Path(__file__).parent / "fixtures"


@pytest.fixture(scope="module")
def risk(pipeline_run):
    return pd.read_parquet(pipeline_run["gold"] / "gold_product_supply_risk").set_index("product_id")


def test_every_demo_scenario_behaves_as_designed(risk):
    s = risk["demo_scenario"].to_dict()
    assert set(s.values()) == {"normal_supply", "low_stock", "late_shipment", "concentrated_sourcing", "port_disruption", "missing_data"}
    assert risk.loc["MCU001", "gap_status"] == "covered"                                   # normal supply
    assert risk.loc["BMS001", "gap_status"] == "gap" and risk.loc["BMS001", "coverage_shorter_than_reorder_window"]
    assert risk.loc["MTR001", "gap_status"] == "gap" and risk.loc["MTR001", "arriving_too_late_units"] == 9000
    bat = risk.loc["BAT001"]                                                                 # risk without a gap
    assert bat["gap_status"] == "covered" and bat["import_concentration"] >= 0.6 and bat["import_concentration_source"] == "trade_real"
    assert "Qualify a second source" in bat["suggested_actions"]
    cel = risk.loc["CEL001"]                                                                 # port delay creates the gap
    assert cel["gap_status"] == "gap" and cel["expected_delay_days"] == 4 and cel["arriving_too_late_units"] == 20000
    chg = risk.loc["CHG001"]                                                                 # missing data is reported, never guessed
    assert chg["gap_status"] == "no_data" and pd.isna(chg["supply_gap_units"]) and pd.isna(chg["risk_score"])
    assert chg["risk_band"] == "Unknown" and chg["data_quality"] == "no_data"
    assert "Collect a current inventory snapshot" in chg["suggested_actions"]


def test_port_delay_is_the_cause_of_the_cel001_gap(risk):
    r = risk.loc["CEL001"]
    pos = dict(component="CEL001", horizon_days=30, forecast_demand_units=r["forecast_demand_units"],
               on_hand_units=r["on_hand_units"], reserved_units=r["reserved_units"], safety_stock_units=r["safety_stock_units"],
               in_transit=tuple(Shipment(s["quantity_units"], s["eta_days"]) for s in json.loads(r["shipments_json"])))
    assert calculate_supply_gap(SupplyPosition(**pos, expected_delay_days=0))["supply_gap_units"] == 0
    assert calculate_supply_gap(SupplyPosition(**pos, expected_delay_days=4))["supply_gap_units"] == r["supply_gap_units"]


def test_spark_sg1_equals_the_python_formula_for_every_row(risk):
    for pid, r in risk.iterrows():
        if r["gap_status"] == "no_data":
            continue
        ships = tuple(Shipment(s["quantity_units"], s["eta_days"]) for s in json.loads(r["shipments_json"] or "[]"))
        py = calculate_supply_gap(SupplyPosition(
            component=pid, horizon_days=r["horizon_days"], forecast_demand_units=r["forecast_demand_units"],
            on_hand_units=r["on_hand_units"], reserved_units=r["reserved_units"], safety_stock_units=r["safety_stock_units"],
            in_transit=ships, supplier_lead_time_days=r["supplier_lead_time_days"], expected_delay_days=r["expected_delay_days"]))
        assert py["supply_gap_units"] == pytest.approx(r["supply_gap_units"]), pid
        assert py["coverage_days"] == pytest.approx(r["coverage_days"]), pid
        assert py["terms"]["arriving_in_time_units"] == r["arriving_in_time_units"], pid
        assert py["coverage_shorter_than_reorder_window"] == bool(r["coverage_shorter_than_reorder_window"]), pid


def test_risk_score_is_rs2_of_the_stored_components(risk):
    import tomllib
    weights = tomllib.loads((ROOT / "config" / "policy.toml").read_text())["product_risk_weights"]
    for pid, r in risk.iterrows():
        if r["gap_status"] == "no_data":
            continue
        n = lambda v: None if pd.isna(v) else float(v)  # noqa: E731
        got = product_risk_score(n(r["gap_ratio"]), bool(r["coverage_shorter_than_reorder_window"]), n(r["import_concentration"]),
                                 n(r["disruption_score"]), n(r["port_delay_score"]), n(r["weather_score"]), weights)
        assert got["score"] == pytest.approx(r["risk_score"]), pid
        assert r["risk_formula"] == "RS-2" and "disruption" in r["risk_missing_inputs"]  # no news loaded in this run


def test_supply_gap_and_risk_are_separate_columns(risk):
    covered = risk[risk["gap_status"] == "covered"]
    assert (covered["supply_gap_units"] == 0).all() and covered["risk_score"].notna().all()


def test_every_product_row_is_labelled_synthetic_and_names_its_real_inputs(risk):
    labelled = risk[risk["gap_status"] != "no_data"]
    assert set(labelled["data_quality"]) == {"synthetic_demo"}
    assert set(risk.loc[["BAT001", "CEL001"], "real_inputs"]) == {"trade_concentration"}


def test_unit_demand_forecast_is_chosen_by_backtest(pipeline_run):
    fc = pd.read_parquet(pipeline_run["gold"] / "gold_demand_forecast")
    bt = pd.read_parquet(pipeline_run["gold"] / "gold_demand_forecast_backtest")
    for _, r in fc.iterrows():
        b = bt[(bt["product_id"] == r["product_id"])].sort_values("mean_wape")
        assert b.iloc[0]["model"] == r["model"] and set(b["model"]) == {"trailing_mean_28", "seasonal_naive_7", "weekday_mean_8w"}
        assert r["status"] == "ok" and r["forecast_units"] > 0


def test_forecast_rejects_a_series_with_missing_days():
    from evsg.forecast.demand_units import forecast_units
    idx = pd.date_range("2026-01-01", periods=120, freq="D").delete(50)
    with pytest.raises(ValueError, match="missing days"):
        forecast_units(pd.Series(1.0, index=idx))


def test_inventory_coverage_and_supplier_performance(pipeline_run):
    inv = pd.read_parquet(pipeline_run["gold"] / "gold_inventory_coverage").set_index("product_id")
    assert "CHG001" not in inv.index
    assert inv.loc["BMS001", "usable_units"] == 7500                           # 8,000 on hand - 500 reserved
    assert inv.loc["BMS001", "coverage_days"] == pytest.approx(7500 / inv.loc["BMS001", "avg_daily_demand_28d"])
    sp = pd.read_parquet(pipeline_run["gold"] / "gold_supplier_performance")
    assert sp["on_time_rate"].between(0, 1).all() and (sp["orders_received"] > 10).all()


# --------------------------------------------------------------------------- metric rules
@pytest.mark.parametrize("rain,wind,flood,cyc,want", [
    (0, 10, 0, 0, "Low"), (64.5, 0, 0, 0, "Medium"), (64.4, 61.9, 0, 0, "Low"), (10, 62, 0, 0, "Medium"),
    (115.6, 0, 0, 0, "High"), (0, 0, 1, 0, "High"), (0, 0, 0, 1, "High"), (None, None, None, None, None)])
def test_weather_rule_wx1_python_and_spark_agree(spark, rain, wind, flood, cyc, want):
    from pyspark.sql import functions as F
    from evsg.analytics.features import weather_severity_col
    assert weather_severity(rain, wind, flood, cyc) == want
    fl = lambda v: None if v is None else float(v)  # noqa: E731
    df = spark.createDataFrame([(fl(rain), fl(wind), flood, cyc)], "r double, w double, f int, c int")
    got = df.select(weather_severity_col(F.col("r"), F.col("w"), F.col("f"), F.col("c")).alias("s")).first()["s"]
    assert got == want


def test_delay_and_port_scores():
    assert expected_delay_days(None) == 0 and expected_delay_days(0) == 0
    assert expected_delay_days(1) == 1 and expected_delay_days(24) == 1 and expected_delay_days(25) == 2
    assert port_delay_score(36) == 0.5 and port_delay_score(200) == 1.0 and port_delay_score(None) is None


def test_rs2_hand_calculation_and_bands():
    # 0.3*0.5 + 0.15*1 + 0.2*0.8 + 0.15*0.5 + 0.1*1 = 0.15+0.15+0.16+0.075+0.1 = 0.635, disruption missing -> / 0.9
    r = product_risk_score(0.5, True, 0.8, None, 0.5, 1.0)
    assert r["score"] == pytest.approx(0.635 / 0.9) and r["missing_inputs"] == ["disruption"]
    assert sum(r["contributions"].values()) == pytest.approx(r["score"])
    assert (risk_band(0.7), risk_band(0.4), risk_band(0.1), risk_band(None)) == ("High", "Medium", "Low", "Unknown")


def test_no_shipment_case():
    r = calculate_supply_gap(SupplyPosition("x", 30, 3000, 1000, safety_stock_units=0, in_transit=()))
    assert r["supply_gap_units"] == 2000 and r["terms"]["arriving_in_time_units"] == 0


# --------------------------------------------------------------------------- data quality gate
def _copy_syn(tmp_path):
    d = tmp_path / "syn"
    shutil.copytree(SYN, d)
    return d


def test_bad_oem_rows_are_quarantined_with_reasons(spark, tmp_path):
    from evsg.analytics.oem_silver import build_oem_silver
    from evsg.validation.oem_checks import run_oem_checks
    syn = _copy_syn(tmp_path)
    with open(syn / "demand_history.csv", "a") as fh:
        fh.write("2026-11-27,BMS001,Pune,-5,synthetic_demo\n")          # negative demand
        fh.write("2026-11-27,ZZZ999,Pune,10,synthetic_demo\n")          # unknown product
        fh.write("not-a-date,BMS001,Pune,10,synthetic_demo\n")          # malformed
        fh.write("2026-11-26,BMS001,Pune,10,\n")                        # no provenance
    inv = pd.read_csv(syn / "inventory_snapshot.csv")
    inv.loc[0, "reserved_units"] = inv.loc[0, "on_hand_units"] + 1      # reserved above on hand
    inv.to_csv(syn / "inventory_snapshot.csv", index=False)
    silver = tmp_path / "silver"
    build_oem_silver(spark, syn, silver)
    q = pd.read_parquet(silver / "quarantine_oem_demand_history")
    assert {"negative or missing demand", "unknown product_id", "malformed line or wrong type", "provenance missing or unknown"} <= set(q["reject_reason"])
    assert set(pd.read_parquet(silver / "quarantine_oem_inventory_snapshot")["reject_reason"]) == {"reserved above on hand"}
    failed = {r.id for r in run_oem_checks(spark, silver) if not r.passed and r.severity == "ERROR"}
    assert "O02" in failed


def test_pipeline_refuses_gold_when_oem_data_is_broken(tmp_path):
    from evsg import pipeline
    syn = _copy_syn(tmp_path)
    with open(syn / "purchase_orders.csv", "a") as fh:
        fh.write("PO99999,SUP999,BMS001,Pune,2026-11-01,2026-11-20,2026-11-20,,100,in_transit,JNPT,synthetic_demo\n")
    code = pipeline.run("all", raw_dir=ROOT / "data" / "raw", lake_dir=tmp_path / "lake", output_dir=tmp_path / "out",
                        synthetic_dir=syn)
    assert code == 1 and not (tmp_path / "lake" / "gold").exists()


def test_location_aliases_are_standardised(spark):
    from pyspark.sql import functions as F
    from evsg.analytics.oem_silver import standard_location
    df = spark.createDataFrame([("Bangalore",), (" Nhava Sheva ",), ("JNPA",), ("Pune",), ("Kochi",), ("",)], "x string")
    got = [r[0] for r in df.select(standard_location(F.col("x"))).collect()]
    assert got == ["Bengaluru", "JNPT", "JNPT", "Pune", "Kochi", None]


# --------------------------------------------------------------------------- live payloads from the landing zone
def _landing(tmp_path):
    land = tmp_path / "landing"
    g = land / "bronze/gdelt_doc/ingest_date=2026-11-27/run_id=sched-1/query=india_logistics"
    g.mkdir(parents=True)
    shutil.copy(FIX / "gdelt_artlist.json", g / "artlist.json")
    g2 = land / "bronze/gdelt_doc/ingest_date=2026-11-27/run_id=sched-2/query=india_logistics"   # same articles again
    g2.mkdir(parents=True)
    shutil.copy(FIX / "gdelt_artlist.json", g2 / "artlist.json")
    m = land / "bronze/open_meteo/ingest_date=2026-11-27/run_id=sched-1/location=Pune"
    m.mkdir(parents=True)
    shutil.copy(FIX / "open_meteo_forecast.json", m / "forecast.json")
    from evsg.streaming.envelope import make_event
    s = land / "bronze/news_stream/ingest_date=2026-11-27"
    s.mkdir(parents=True)
    env = make_event({"id": "demo-2", "published_at": "2026-11-26T08:00:00Z", "title": "Flooding near Chennai disrupts roads",
                      "text": "for 2 days", "source": "synthetic-demo"}, "demo", "r1", 0)
    for name in ("part-news.events-p0-o0-0.jsonl", "part-news.events-p0-o0-0-replay.jsonl"):   # a replayed batch
        (s / name).write_text(json.dumps(env) + "\n")
    return land


def test_landing_payloads_feed_silver_and_disruption_features(spark, tmp_path):
    from evsg.analytics.features import disruption_features
    from evsg.analytics.oem_silver import build_oem_silver
    land = _landing(tmp_path)
    silver, gold = tmp_path / "silver", tmp_path / "gold"
    gold.mkdir()
    build_oem_silver(spark, SYN, silver, land)
    wx = pd.read_parquet(silver / "silver_weather_daily")
    pune = wx[(wx["location"] == "Pune")].set_index(wx[wx["location"] == "Pune"]["date"].astype(str))
    assert pune.loc["2026-11-29", "provenance"] == "real_public" and pune.loc["2026-11-29", "rainfall_mm"] == 85.0
    assert pune.loc["2026-11-20", "provenance"] == "synthetic_demo"          # no real row for that day
    assert not wx.duplicated(["date", "location"]).any()
    news = pd.read_parquet(silver / "silver_news_items")
    assert len(news) == 4                                                    # 3 GDELT (twice) + 1 stream (twice) -> de-duplicated
    assert set(news["provenance"]) == {"real_public", "synthetic_demo"}
    disruption_features(spark, silver, gold, date(2026, 11, 27), news_until=date(2026, 11, 27))
    ev = pd.read_parquet(gold / "gold_disruption_events")
    assert set(ev["location"]) == {"Pune", "JNPT", "Chennai"}
    feat = pd.read_parquet(gold / "gold_disruption_features").set_index("location")
    assert feat.loc["Pune", "disruption_score"] == pytest.approx(1 / 3) and feat.loc["Pune", "data_quality"] == "heuristic"
    assert feat.loc["Bengaluru", "disruption_score"] == 0 and feat.loc["Bengaluru", "events_30d"] == 0
    assert (feat["headlines_checked"] > 0).all()
    # the news window ends today, not on the synthetic OEM as-of date: 60 days later nothing is in the window
    disruption_features(spark, silver, gold, date(2026, 11, 27), news_until=date(2027, 1, 26))
    later = pd.read_parquet(gold / "gold_disruption_features").set_index("location")
    assert (later["events_30d"] == 0).all() and (later["headlines_checked"] == 0).all()
    assert str(later["as_of_date"].iloc[0]) == "2027-01-26"


def test_news_window_ends_today_but_never_before_the_oem_date(monkeypatch):
    from evsg.analytics.features import news_window_end
    monkeypatch.delenv("EVSG_NEWS_AS_OF", raising=False)
    assert news_window_end(date(2026, 11, 27), today=date(2026, 12, 7)) == date(2026, 12, 7)
    assert news_window_end(date(2026, 11, 27), today=date(2026, 11, 1)) == date(2026, 11, 27)
    monkeypatch.setenv("EVSG_NEWS_AS_OF", "2026-12-01")
    assert news_window_end(date(2026, 11, 27)) == date(2026, 12, 1)


def test_synthetic_generator_is_deterministic(tmp_path):
    from evsg.synthetic.generate import generate
    generate(tmp_path)
    for f in sorted(SYN.glob("*")):
        assert (tmp_path / f.name).read_bytes() == f.read_bytes(), f.name


def test_every_synthetic_row_is_stamped():
    for f in SYN.glob("*.csv"):
        df = pd.read_csv(f)
        assert (df["provenance"] == "synthetic_demo").all(), f.name
    assert "fictional" in (SYN / "_generation.json").read_text().lower()
