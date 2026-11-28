"""Job 08: the product-level decision table, gold_product_supply_risk (plus gold_inbound_shipments).

One row per product and plant. Spark joins the curated tables and evaluates the supply gap
(formula SG-1) with Spark expressions. The table is small (one row per product), so the heuristic
risk score (RS-2), the risk drivers and the suggested actions are added with the same Python
functions that the MCP tools use. That keeps exactly one implementation of each rule.

Supply gap and risk score stay separate columns: a product can have a large risk score and no
gap (ample stock, concentrated sourcing), or a gap with a low external risk.
"""
from __future__ import annotations

import json
from datetime import date
from pathlib import Path

import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from evsg.analytics.features import rd
from evsg.metrics.supply_gap import port_delay_score, product_risk_score, risk_band, WEATHER_SCORE
from evsg.transform.gold import _save


def _gold(spark, gold: Path, name: str):
    return spark.read.parquet(str(Path(gold) / name))


def build_supply_risk(spark: SparkSession, silver: Path, gold: Path, as_of: date, policy: dict) -> dict:
    th = policy["product_thresholds"]
    horizon = int(th["horizon_days"])
    pm = rd(spark, silver, "silver_product_master").select(
        "product_id", "product_name", "component_category", F.col("plant_location").alias("location"), "criticality",
        "preferred_supplier_id", "demo_scenario", F.col("provenance").alias("product_provenance"))
    fc = _gold(spark, gold, "gold_demand_forecast").select(
        "product_id", "location", F.col("forecast_units").alias("forecast_demand_units"), F.col("model").alias("forecast_model"),
        F.col("best_mean_wape").alias("forecast_backtest_wape"), F.col("provenance").alias("demand_provenance"))
    inv = _gold(spark, gold, "gold_inventory_coverage").select(
        "product_id", "location", "snapshot_date", "on_hand_units", "reserved_units", "safety_stock_units",
        F.col("provenance").alias("inventory_provenance"))
    ports = _gold(spark, gold, "gold_port_features").select("port", "latest_delay_hours", "latest_status")

    # inbound shipments with their port delay (ED-1) -------------------------------------------------
    po = rd(spark, silver, "silver_purchase_orders").filter(F.col("status").isin("in_transit", "delayed"))
    ship = (po.join(ports, po["destination_port"] == ports["port"], "left").drop("port")
              .withColumn("eta_days", F.greatest(F.lit(0), F.datediff("eta_date", F.lit(as_of))))
              .withColumn("port_delay_days", F.when(F.col("latest_delay_hours") > 0, F.ceil(F.col("latest_delay_hours") / 24.0))
                          .otherwise(F.lit(0)).cast("double"))
              .withColumn("as_of_date", F.lit(as_of)))
    counts = {"gold_inbound_shipments": _save(ship.orderBy("product_id", "eta_date"), gold, "gold_inbound_shipments")}
    # SG-1 applies ONE expected delay to all shipments of a product: the largest port delay among them.
    delay = ship.groupBy("product_id", "location").agg(
        F.max("port_delay_days").alias("expected_delay_days"), F.max("latest_delay_hours").alias("port_delay_hours"),
        F.concat_ws(",", F.array_sort(F.collect_set("destination_port"))).alias("inbound_ports"))
    ship_d = ship.join(delay.select("product_id", "location", "expected_delay_days"), ["product_id", "location"])
    in_time = F.col("eta_days") + F.col("expected_delay_days") <= F.lit(horizon)
    arr = ship_d.groupBy("product_id", "location").agg(
        F.sum("quantity_units").alias("in_transit_units"),
        F.sum(F.when(in_time, F.col("quantity_units")).otherwise(0)).alias("arriving_in_time_units"),
        F.sum(F.when(~in_time, F.col("quantity_units")).otherwise(0)).alias("arriving_too_late_units"),
        F.to_json(F.collect_list(F.struct("po_id", "supplier_id", "quantity_units", "eta_days", "status", "destination_port"))).alias("shipments_json"))

    sup = _gold(spark, gold, "gold_supplier_performance").select(
        F.col("supplier_id").alias("preferred_supplier_id"), "product_id", F.col("country").alias("preferred_supplier_country"),
        F.coalesce(F.col("avg_lead_time_days"), F.col("contract_lead_time_days").cast("double")).alias("supplier_lead_time_days"),
        F.when(F.col("avg_lead_time_days").isNotNull(), F.lit("observed_average")).otherwise(F.lit("contract")).alias("lead_time_basis"),
        F.col("on_time_rate").alias("supplier_on_time_rate"))
    trade = _gold(spark, gold, "gold_product_trade_map").select(
        "product_id", "import_concentration", "import_concentration_source", "trade_top_country", "trade_year",
        "top_supplier_country", "supplier_countries")
    dis = _gold(spark, gold, "gold_disruption_features").select(
        "location", "disruption_score", F.col("events_30d").alias("disruption_events_30d"), F.col("data_quality").alias("disruption_quality"))
    wx = _gold(spark, gold, "gold_weather_features").select(
        "location", "weather_severity_next7d", F.col("provenance").alias("weather_provenance"))

    base = (pm.join(fc, ["product_id", "location"], "left").join(inv, ["product_id", "location"], "left")
              .join(delay, ["product_id", "location"], "left").join(arr, ["product_id", "location"], "left")
              .join(sup, ["preferred_supplier_id", "product_id"], "left").join(trade, "product_id", "left")
              .join(dis, "location", "left").join(wx, "location", "left")
              .fillna({"expected_delay_days": 0.0, "in_transit_units": 0, "arriving_in_time_units": 0, "arriving_too_late_units": 0}))

    # SG-1 in Spark ------------------------------------------------------------------------------------
    known = F.col("on_hand_units").isNotNull() & F.col("forecast_demand_units").isNotNull()
    usable = F.col("on_hand_units") - F.col("reserved_units")
    gap = F.greatest(F.lit(0.0), F.col("forecast_demand_units") + F.col("safety_stock_units") - usable - F.col("arriving_in_time_units"))
    daily = F.col("forecast_demand_units") / F.lit(float(horizon))
    coverage = F.when(known & (daily > 0), usable / daily)
    window = F.col("supplier_lead_time_days") + F.col("expected_delay_days")
    t = (base.withColumn("as_of_date", F.lit(as_of)).withColumn("horizon_days", F.lit(horizon))
             .withColumn("usable_stock_units", F.when(known, usable))
             .withColumn("supply_gap_units", F.when(known, gap))
             .withColumn("daily_demand_units", F.when(known, daily))
             .withColumn("coverage_days", coverage)
             .withColumn("reorder_window_days", F.when(F.col("supplier_lead_time_days").isNotNull(), window))
             .withColumn("coverage_shorter_than_reorder_window",
                         F.when(coverage.isNotNull() & F.col("supplier_lead_time_days").isNotNull(), coverage < window))
             .withColumn("gap_status", F.when(~known, F.lit("no_data")).when(gap > 0, F.lit("gap")).otherwise(F.lit("covered"))))
    pdf = t.toPandas()
    pdf = add_risk_and_actions(pdf, policy)
    counts["gold_product_supply_risk"] = _save(spark.createDataFrame(pdf), gold, "gold_product_supply_risk")
    return counts


def _fmt(x, digits=0):
    return "n/a" if x is None or (isinstance(x, float) and pd.isna(x)) else f"{x:,.{digits}f}"


def _val(row, col):
    v = row.get(col)
    if v is None:
        return None
    try:
        if pd.isna(v):
            return None
    except (TypeError, ValueError):
        pass
    return v.item() if hasattr(v, "item") else v


def add_risk_and_actions(pdf: pd.DataFrame, policy: dict) -> pd.DataFrame:
    th = policy["product_thresholds"]
    conc_high = policy["thresholds"]["concentration_high"]
    out_rows = []
    for _, r in pdf.iterrows():
        row = {k: _val(r, k) for k in pdf.columns}
        demand, gap = row["forecast_demand_units"], row["supply_gap_units"]
        gap_ratio = (gap / demand) if (gap is not None and demand) else None
        port_score = port_delay_score(row["port_delay_hours"], th["port_delay_scale_hours"]) if row.get("port_delay_hours") is not None \
            else (0.0 if row.get("inbound_ports") == "" else None)
        wx_score = WEATHER_SCORE.get(row["weather_severity_next7d"]) if row.get("weather_severity_next7d") else None
        risk = product_risk_score(gap_ratio, row["coverage_shorter_than_reorder_window"], row["import_concentration"],
                                  row["disruption_score"], port_score, wx_score, policy["product_risk_weights"])
        if row["gap_status"] == "no_data":
            # The two heaviest inputs (gap, reorder window) are unknown. A score from the remaining
            # external signals alone would look more certain than it is, so none is given.
            risk = {**risk, "score": None, "contributions": {}}
        row.update({"gap_ratio": gap_ratio, "port_delay_score": port_score, "weather_score": wx_score,
                    "risk_score": risk["score"], "risk_band": risk_band(risk["score"], th["risk_high"], th["risk_medium"]),
                    "risk_formula": "RS-2", "risk_missing_inputs": ",".join(risk["missing_inputs"]),
                    "risk_contributions_json": json.dumps({k: round(v, 4) for k, v in risk.get("contributions", {}).items()})})
        row["risk_drivers"] = " | ".join(drivers(row, conc_high))
        row["suggested_actions"] = " | ".join(actions(row, conc_high, th))
        provs = {p for p in (row.get("product_provenance"), row.get("demand_provenance"), row.get("inventory_provenance")) if p}
        row["data_quality"] = "no_data" if row["gap_status"] == "no_data" else (
            "synthetic_demo" if any("synthetic" in p for p in provs) else "real")
        row["real_inputs"] = ",".join(sorted(x for x in (
            "trade_concentration" if row.get("import_concentration_source") == "trade_real" else None,
            "weather" if "real_public" in (row.get("weather_provenance") or "") else None,
            "news" if row.get("disruption_quality") == "heuristic" else None) if x))
        out_rows.append(row)
    return pd.DataFrame(out_rows)


def drivers(row: dict, conc_high: float) -> list[str]:
    d = []
    if row["gap_status"] == "no_data":
        d.append("Inventory or demand data missing: gap cannot be computed")
    elif row["supply_gap_units"] and row["supply_gap_units"] > 0:
        d.append(f"Supply gap {_fmt(row['supply_gap_units'])} units over {row['horizon_days']} days")
    if row.get("arriving_too_late_units"):
        d.append(f"{_fmt(row['arriving_too_late_units'])} in-transit units arrive after the horizon")
    if row.get("coverage_shorter_than_reorder_window"):
        d.append(f"Coverage {_fmt(row['coverage_days'], 1)} days is shorter than the reorder window "
                 f"{_fmt(row['reorder_window_days'], 1)} days")
    if row.get("import_concentration") is not None and row["import_concentration"] >= conc_high:
        src = "TradeStat, real" if row.get("import_concentration_source") == "trade_real" else "supplier capacity, synthetic"
        d.append(f"Sourcing concentration {row['import_concentration'] * 100:.1f}% ({src})")
    if row.get("port_delay_hours") and row["port_delay_hours"] >= 24:
        d.append(f"Port delay {_fmt(row['port_delay_hours'])} hours at {row.get('inbound_ports')}")
    if row.get("weather_severity_next7d") in ("High", "Medium"):
        d.append(f"Weather {row['weather_severity_next7d']} at {row['location']} in the next 7 days")
    if row.get("disruption_score"):
        d.append(f"Disruption score {row['disruption_score']:.2f} from {row.get('disruption_events_30d', 0)} news events")
    return d or ["No risk rule triggered"]


def actions(row: dict, conc_high: float, th: dict) -> list[str]:
    """PA-1: rule-based suggestions for a human buyer. Nothing is ordered or sent automatically."""
    a = []
    if row["gap_status"] == "no_data":
        a.append(f"Collect a current inventory snapshot for {row['product_id']} at {row['location']} before deciding")
        return a
    if row["supply_gap_units"] and row["supply_gap_units"] > 0:
        a.append(f"Cover the shortfall of {_fmt(row['supply_gap_units'])} units: expedite open orders or place a new order")
    if row.get("coverage_shorter_than_reorder_window"):
        a.append("Order now: a normal reorder would arrive after stock runs out")
    if row.get("arriving_too_late_units"):
        a.append("Chase the supplier on late shipments or split them (partial air freight)")
    if row.get("port_delay_hours") and row["port_delay_hours"] >= 24:
        a.append("Consider an alternative port or route for inbound shipments")
    if row.get("import_concentration") is not None and row["import_concentration"] >= conc_high:
        a.append("Qualify a second source in a different country")
    if row.get("weather_severity_next7d") == "High":
        a.append(f"Plan for weather disruption at {row['location']}: pre-position stock and confirm transport")
    return a or ["No action needed under current rules; keep monitoring"]
