"""Jobs 02-07: curated feature tables (Gold) from Silver. Each function is one job and can be rerun alone.

  02 demand_features        gold_product_daily_demand, gold_demand_forecast, gold_demand_forecast_backtest
  03 inventory_metrics      gold_inventory_coverage
  04 supplier_metrics       gold_supplier_performance
  05 trade_dependency       gold_trade_dependency_by_country, gold_product_trade_map
  06 disruption_features    gold_disruption_events, gold_disruption_features
  07 port_weather_features  gold_port_features, gold_weather_features

`as_of` is the analysis date. By default it is the latest inventory snapshot date (the OEM data
"today"); set EVSG_AS_OF to override. Windows such as "last 7 days" are relative to it.
"""
from __future__ import annotations

import os
from datetime import date, timedelta
from pathlib import Path

import pandas as pd
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql.window import Window

from evsg.forecast.demand_units import forecast_units
from evsg.metrics.supply_gap import IMD_HEAVY_MM, IMD_VERY_HEAVY_MM
from evsg.news.classifier import SEVERITY_WEIGHT
from evsg.streaming.spark_stream import classify_udf
from evsg.transform.gold import _save

PLACES = ["Pune", "Chennai", "Bengaluru", "JNPT", "Mundra", "Mumbai"]


def rd(spark: SparkSession, silver: Path, name: str) -> DataFrame:
    return spark.read.parquet(str(Path(silver) / name))


def resolve_as_of(spark: SparkSession, silver: Path) -> date:
    env = os.environ.get("EVSG_AS_OF")
    if env:
        return date.fromisoformat(env)
    return rd(spark, silver, "silver_inventory_snapshot").agg(F.max("snapshot_date")).first()[0]


# 02 ---------------------------------------------------------------------------------------------------
def demand_features(spark, silver, gold, as_of: date, horizon: int = 30) -> dict:
    dm = rd(spark, silver, "silver_demand_daily").filter(F.col("date") <= F.lit(as_of))
    w = Window.partitionBy("product_id", "location").orderBy("date")
    feat = (dm.withColumn("avg_7d", F.avg("demand_units").over(w.rowsBetween(-6, 0)))
              .withColumn("avg_28d", F.avg("demand_units").over(w.rowsBetween(-27, 0)))
              .withColumn("avg_28d_prev", F.lag("avg_28d", 28).over(w))
              .withColumn("demand_growth_28d", F.col("avg_28d") / F.col("avg_28d_prev") - 1)
              .drop("avg_28d_prev"))
    counts = {"gold_product_daily_demand": _save(feat.orderBy("product_id", "date"), gold, "gold_product_daily_demand")}

    pdf = dm.select("date", "product_id", "location", "demand_units", "provenance").toPandas()
    rows, bt_rows = [], []
    for (pid, loc), g in pdf.groupby(["product_id", "location"]):
        s = pd.Series(g["demand_units"].to_numpy(float), index=pd.DatetimeIndex(pd.to_datetime(g["date"]))).sort_index()
        prov = ",".join(sorted(set(g["provenance"])))
        try:
            fc = forecast_units(s, horizon)
        except ValueError as exc:
            rows.append({"product_id": pid, "location": loc, "as_of_date": as_of, "horizon_days": horizon, "model": None,
                         "forecast_units": None, "daily_rate": None, "best_mean_wape": None,
                         "last_observed_date": None, "status": f"no_forecast: {exc}", "provenance": prov})
            continue
        rows.append({"product_id": pid, "location": loc, "as_of_date": as_of, "horizon_days": horizon, "model": fc["model"],
                     "forecast_units": float(round(fc["forecast_units"])), "daily_rate": float(fc["daily_rate"]),
                     "best_mean_wape": float(fc["backtest"][0]["mean_wape"]), "last_observed_date": fc["last_observed_date"],
                     "status": "ok", "provenance": prov})
        bt_rows += [{"product_id": pid, "location": loc, **b} for b in fc["backtest"]]
    schema = T.StructType([T.StructField("product_id", T.StringType()), T.StructField("location", T.StringType()),
                           T.StructField("as_of_date", T.DateType()), T.StructField("horizon_days", T.IntegerType()),
                           T.StructField("model", T.StringType()), T.StructField("forecast_units", T.DoubleType()),
                           T.StructField("daily_rate", T.DoubleType()), T.StructField("best_mean_wape", T.DoubleType()),
                           T.StructField("last_observed_date", T.StringType()), T.StructField("status", T.StringType()),
                           T.StructField("provenance", T.StringType())])
    fc_df = spark.createDataFrame([tuple(r[f.name] for f in schema) for r in rows], schema)
    counts["gold_demand_forecast"] = _save(fc_df.orderBy("product_id"), gold, "gold_demand_forecast")
    bt = pd.DataFrame(bt_rows) if bt_rows else pd.DataFrame(columns=["product_id", "location", "model", "folds", "mean_wape",
                                                                     "worst_wape", "mean_total_error_pct"])
    counts["gold_demand_forecast_backtest"] = _save(spark.createDataFrame(bt), gold, "gold_demand_forecast_backtest")
    return counts


# 03 ---------------------------------------------------------------------------------------------------
def inventory_metrics(spark, silver, gold, as_of: date) -> dict:
    inv = rd(spark, silver, "silver_inventory_snapshot").filter(F.col("snapshot_date") <= F.lit(as_of))
    latest = Window.partitionBy("product_id", "location").orderBy(F.desc("snapshot_date"))
    inv = inv.withColumn("_r", F.row_number().over(latest)).filter("_r = 1").drop("_r")
    dm = rd(spark, silver, "silver_demand_daily").filter(
        (F.col("date") <= F.lit(as_of)) & (F.col("date") > F.date_sub(F.lit(as_of), 28)))
    avg = dm.groupBy("product_id", "location").agg((F.sum("demand_units") / 28.0).alias("avg_daily_demand_28d"))
    out = (inv.join(avg, ["product_id", "location"], "left")
              .withColumn("usable_units", F.col("on_hand_units") - F.col("reserved_units"))
              .withColumn("coverage_days", F.when(F.col("avg_daily_demand_28d") > 0,
                                                  F.col("usable_units") / F.col("avg_daily_demand_28d")))
              .withColumn("below_safety_stock", F.col("usable_units") < F.col("safety_stock_units"))
              .withColumn("below_reorder_point", F.col("usable_units") < F.col("reorder_point_units"))
              .withColumn("snapshot_age_days", F.datediff(F.lit(as_of), F.col("snapshot_date")))
              .withColumn("as_of_date", F.lit(as_of)))
    return {"gold_inventory_coverage": _save(out.orderBy("product_id"), gold, "gold_inventory_coverage")}


# 04 ---------------------------------------------------------------------------------------------------
def supplier_metrics(spark, silver, gold, as_of: date) -> dict:
    po = rd(spark, silver, "silver_purchase_orders")
    rec = po.filter((F.col("status") == "received") & (F.col("received_date") <= F.lit(as_of)))
    rec = rec.withColumn("lead_days", F.datediff("received_date", "order_date")).withColumn(
        "on_time", (F.col("received_date") <= F.col("promised_date")).cast("int"))
    perf = rec.groupBy("supplier_id", "product_id").agg(
        F.count("*").alias("orders_received"), F.avg("lead_days").alias("avg_lead_time_days"),
        F.stddev_samp("lead_days").alias("lead_time_std_days"), F.avg("on_time").alias("on_time_rate"),
        F.sum("quantity_units").alias("units_received"), F.max("received_date").alias("last_received_date"))
    open_ = po.filter(F.col("status").isin("in_transit", "delayed")).groupBy("supplier_id", "product_id").agg(
        F.sum("quantity_units").alias("open_order_units"), F.count("*").alias("open_orders"))
    sm = rd(spark, silver, "silver_supplier_master")
    out = (sm.join(perf, ["supplier_id", "product_id"], "left").join(open_, ["supplier_id", "product_id"], "left")
             .fillna({"open_order_units": 0, "open_orders": 0})
             .withColumn("spare_monthly_capacity_units", F.col("monthly_capacity_units") - F.col("open_order_units"))
             .withColumn("as_of_date", F.lit(as_of)))
    return {"gold_supplier_performance": _save(out.orderBy("product_id", "supplier_id"), gold, "gold_supplier_performance")}


# 05 ---------------------------------------------------------------------------------------------------
def trade_dependency(spark, silver, gold) -> dict:
    """Country shares of real TradeStat import value, and how each product maps to trade data.

    TradeStat covers one broad commodity ("ACCUMULATORS AND BATTERIES", HS 8507) for 13 downloaded
    origin countries. Products with an HS 8507xx code use it as a proxy; others have no trade data,
    so their concentration input falls back to the (synthetic) supplier-capacity split by country."""
    ts = rd(spark, silver, "silver_tradestat_monthly")
    cy = ts.groupBy("country", "year").agg(F.sum("usd_m").alias("usd_m"), F.count("*").alias("months_available"))
    w = Window.partitionBy("year")
    cy = (cy.withColumn("total_usd_m", F.sum("usd_m").over(w)).withColumn("share", F.col("usd_m") / F.col("total_usd_m"))
            .withColumn("rank_in_year", F.row_number().over(w.orderBy(F.desc("usd_m"), "country")))
            .withColumn("countries_covered", F.count("*").over(w)))
    counts = {"gold_trade_dependency_by_country": _save(cy.orderBy("year", "rank_in_year"), gold, "gold_trade_dependency_by_country")}

    latest_year = cy.agg(F.max("year")).first()[0]
    top = cy.filter((F.col("year") == latest_year) & (F.col("rank_in_year") == 1)).first()
    hhi = cy.filter(F.col("year") == latest_year).agg((F.sum(F.col("share") ** 2) * 10000).alias("h")).first()["h"]
    sm = rd(spark, silver, "silver_supplier_master")
    cap = sm.groupBy("product_id", "country").agg(F.sum("monthly_capacity_units").alias("cap"))
    wp = Window.partitionBy("product_id")
    cap = cap.withColumn("cap_share", F.col("cap") / F.sum("cap").over(wp)).withColumn(
        "_r", F.row_number().over(wp.orderBy(F.desc("cap_share"), "country")))
    top_cap = cap.filter("_r = 1").select("product_id", F.col("country").alias("top_supplier_country"),
                                          F.col("cap_share").alias("supplier_country_share"))
    n_countries = cap.groupBy("product_id").agg(F.countDistinct("country").alias("supplier_countries"))
    pm = rd(spark, silver, "silver_product_master").select("product_id", "hs_code")
    mapped = F.coalesce(F.col("hs_code"), F.lit("")).startswith("8507")
    out = (pm.join(top_cap, "product_id", "left").join(n_countries, "product_id", "left")
             .withColumn("trade_data_source", F.when(mapped, F.lit("TradeStat HS 8507 (accumulators and batteries), real")))
             .withColumn("trade_year", F.when(mapped, F.lit(latest_year)))
             .withColumn("trade_top_country", F.when(mapped, F.lit(top["country"])))
             .withColumn("trade_top_share", F.when(mapped, F.lit(float(top["share"]))))
             .withColumn("trade_hhi", F.when(mapped, F.lit(float(hhi))))
             .withColumn("trade_months_available", F.when(mapped, F.lit(int(top["months_available"]))))
             .withColumn("import_concentration", F.coalesce(F.col("trade_top_share"), F.col("supplier_country_share")))
             .withColumn("import_concentration_source", F.when(mapped, F.lit("trade_real"))
                         .when(F.col("supplier_country_share").isNotNull(), F.lit("supplier_capacity_synthetic"))))
    counts["gold_product_trade_map"] = _save(out.orderBy("product_id"), gold, "gold_product_trade_map")
    return counts


# 06 ---------------------------------------------------------------------------------------------------
def news_window_end(as_of: date, today: date | None = None) -> date:
    """News is real and arrives every day, so its window ends today (EVSG_NEWS_AS_OF for repeatable runs),
    never before the OEM as-of date. The synthetic OEM tables keep their own as-of date."""
    env = os.environ.get("EVSG_NEWS_AS_OF")
    today = date.fromisoformat(env) if env else (today or date.today())
    return max(as_of, today)


def disruption_features(spark, silver, gold, as_of: date, scale: float = 3.0, lookback_days: int = 30,
                        news_until: date | None = None) -> dict:
    news_until = news_until or news_window_end(as_of)
    news = rd(spark, silver, "silver_news_items")
    ev = (news.withColumn("ev", classify_udf(F.concat_ws(". ", F.col("title"), F.col("text"))))
              .filter(F.col("ev.event_type").isNotNull())
              .select("event_id", "published_at", F.col("title").alias("headline"), F.col("ev.event_type").alias("event_type"),
                      F.col("ev.location").alias("location_raw"), F.col("ev.severity").alias("severity"),
                      F.col("ev.duration_days").alias("duration_days"), "source", "url", "provenance"))
    from evsg.analytics.oem_silver import standard_location
    ev = ev.withColumn("location", standard_location(F.col("location_raw"))).drop("location_raw")
    counts = {"gold_disruption_events": _save(ev.orderBy(F.desc("published_at")), gold, "gold_disruption_events")}

    sev_w = F.coalesce(*[F.when(F.col("severity") == k, F.lit(v)) for k, v in SEVERITY_WEIGHT.items()], F.lit(0.0))
    day = F.to_date("published_at")
    win = ev.filter((day <= F.lit(news_until)) & (day > F.date_sub(F.lit(news_until), lookback_days)) & F.col("location").isNotNull())
    nday = F.to_date("published_at")
    headlines = news.filter((nday <= F.lit(news_until)) & (nday > F.date_sub(F.lit(news_until), lookback_days))).count()
    agg = win.groupBy("location").agg(
        F.sum(F.when(day > F.date_sub(F.lit(news_until), 7), 1).otherwise(0)).alias("events_7d"),
        F.count("*").alias(f"events_{lookback_days}d"),
        F.sum(F.when(F.col("severity") == "High", 1).otherwise(0)).alias(f"high_severity_{lookback_days}d"),
        F.sum(sev_w).alias("weighted_events"),
        F.concat_ws(",", F.array_sort(F.collect_set("provenance"))).alias("provenance"))
    has_news = news.limit(1).count() > 0
    places = spark.createDataFrame([(p,) for p in PLACES], "location string")
    out = (places.join(agg, "location", "full")
             .fillna({"events_7d": 0, f"events_{lookback_days}d": 0, f"high_severity_{lookback_days}d": 0, "weighted_events": 0.0})
             .withColumn("disruption_score", F.when(F.lit(has_news), F.least(F.lit(1.0), F.col("weighted_events") / scale)))
             .withColumn("data_quality", F.when(F.lit(has_news), F.lit("heuristic")).otherwise(F.lit("no_data")))
             .withColumn("headlines_checked", F.lit(headlines).cast("long"))
             .withColumn("as_of_date", F.lit(news_until)).withColumn("lookback_days", F.lit(lookback_days)))
    counts["gold_disruption_features"] = _save(out.orderBy("location"), gold, "gold_disruption_features")
    return counts


# 07 ---------------------------------------------------------------------------------------------------
def weather_severity_col(rain, wind, flood, cyclone):
    """WX-1 as a Spark expression (same rule as metrics.supply_gap.weather_severity)."""
    return (F.when((F.coalesce(flood, F.lit(0)) == 1) | (F.coalesce(cyclone, F.lit(0)) == 1), F.lit("High"))
             .when(rain.isNull() & wind.isNull(), F.lit(None))
             .when(rain >= IMD_VERY_HEAVY_MM, F.lit("High"))
             .when((rain >= IMD_HEAVY_MM) | (wind >= 62), F.lit("Medium"))
             .otherwise(F.lit("Low")))


def port_weather_features(spark, silver, gold, as_of: date) -> dict:
    ps = rd(spark, silver, "silver_port_status").filter(F.col("date") <= F.lit(as_of))
    lw = Window.partitionBy("port").orderBy(F.desc("date"))
    latest = ps.withColumn("_r", F.row_number().over(lw)).filter("_r = 1").select(
        "port", F.col("date").alias("latest_date"), F.col("vessel_delay_hours").alias("latest_delay_hours"),
        F.col("congestion_level").alias("latest_congestion"), F.col("port_status").alias("latest_status"),
        F.col("weather_condition").alias("latest_weather_condition"), "provenance")
    avg7 = ps.filter(F.col("date") > F.date_sub(F.lit(as_of), 7)).groupBy("port").agg(
        F.avg("vessel_delay_hours").alias("avg_delay_hours_7d"), F.max("vessel_delay_hours").alias("max_delay_hours_7d"))
    ports = (latest.join(avg7, "port", "left").withColumn("as_of_date", F.lit(as_of))
                   .withColumn("snapshot_age_days", F.datediff(F.lit(as_of), F.col("latest_date"))))
    counts = {"gold_port_features": _save(ports.orderBy("port"), gold, "gold_port_features")}

    wx = rd(spark, silver, "silver_weather_daily").withColumn(
        "severity", weather_severity_col(F.col("rainfall_mm"), F.col("wind_speed_kmh"), F.col("flood_alert"), F.col("cyclone_alert")))
    rank = F.when(F.col("severity") == "High", 2).when(F.col("severity") == "Medium", 1).when(F.col("severity") == "Low", 0)
    ahead = wx.filter((F.col("date") >= F.lit(as_of)) & (F.col("date") <= F.date_add(F.lit(as_of), 7)))
    past = wx.filter((F.col("date") < F.lit(as_of)) & (F.col("date") >= F.date_sub(F.lit(as_of), 7)))
    a = ahead.groupBy("location").agg(
        F.max(rank).alias("_rank_next7d"), F.max("rainfall_mm").alias("max_rainfall_mm_next7d"),
        F.max(F.coalesce(F.col("flood_alert"), F.lit(0))).alias("flood_alert_next7d"),
        F.max(F.coalesce(F.col("cyclone_alert"), F.lit(0))).alias("cyclone_alert_next7d"),
        F.count("*").alias("days_available_next7d"),
        F.concat_ws(",", F.array_sort(F.collect_set("provenance"))).alias("provenance"))
    p = past.groupBy("location").agg(F.max(rank).alias("_rank_last7d"), F.sum("rainfall_mm").alias("rainfall_mm_last7d"))
    label = lambda c: F.when(c == 2, "High").when(c == 1, "Medium").when(c == 0, "Low")  # noqa: E731
    out = (a.join(p, "location", "full")
            .withColumn("weather_severity_next7d", label(F.col("_rank_next7d")))
            .withColumn("weather_severity_last7d", label(F.col("_rank_last7d")))
            .drop("_rank_next7d", "_rank_last7d").withColumn("as_of_date", F.lit(as_of)))
    counts["gold_weather_features"] = _save(out.orderBy("location"), gold, "gold_weather_features")
    return counts


def window_dates(as_of: date, days: int) -> tuple[date, date]:
    return as_of - timedelta(days=days - 1), as_of
