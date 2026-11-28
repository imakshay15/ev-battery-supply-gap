"""Job 01 (OEM and live-source part): raw files -> Silver tables (PySpark).

Inputs
  synthetic_dir   CSVs from evsg.synthetic.generate (or an OEM's own export in the same layout)
  landing_dir     optional mirror of S3 Bronze with raw API payloads:
                    bronze/open_meteo/**/location=<loc>/forecast.json   real weather
                    bronze/gdelt_doc/**/artlist.json                   real news (GDELT)
                    bronze/news_stream/**/*.jsonl                      Kafka consumer output (envelopes)
                    bronze/comtrade/**/*.json                          UN Comtrade monthly rows
Rules (same as the public-data silver job)
  * explicit schemas; a malformed CSV line is captured, not silently dropped
  * every rejected row goes to quarantine_<table> with a reason; validation fails if any exists
  * exact duplicates are dropped, conflicting duplicates are quarantined
  * locations and ports use one spelling (Bangalore -> Bengaluru, Nhava Sheva/JNPA -> JNPT)
  * timestamps are UTC; business dates (demand, stock, port, weather) are Indian calendar dates
"""
from __future__ import annotations

from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from evsg.transform.silver import _quarantine_duplicates

S, L, D, I, DT, B = T.StringType(), T.LongType(), T.DoubleType(), T.IntegerType(), T.DateType(), T.BooleanType()
CORRUPT = "_corrupt_record"
PROVENANCES = ["synthetic_demo", "real_public", "user_supplied"]
PO_STATUSES = ["received", "in_transit", "delayed", "cancelled"]
LOCATION_ALIASES = {"bangalore": "Bengaluru", "bengaluru": "Bengaluru", "madras": "Chennai", "chennai port": "Chennai",
                    "chennai": "Chennai", "nhava sheva": "JNPT", "jnpa": "JNPT", "jnpt": "JNPT",
                    "jawaharlal nehru port": "JNPT", "bombay": "Mumbai", "mumbai": "Mumbai", "pune": "Pune",
                    "poona": "Pune", "mundra": "Mundra"}


def _schema(*fields) -> T.StructType:
    return T.StructType([T.StructField(n, t) for n, t in fields] + [T.StructField(CORRUPT, S)])


CSV_SCHEMAS = {
    "product_master": _schema(("product_id", S), ("product_name", S), ("component_category", S), ("plant_location", S),
                              ("hs_code", S), ("unit_cost_inr", D), ("criticality", S), ("shelf_life_days", I),
                              ("preferred_supplier_id", S), ("demo_scenario", S), ("provenance", S)),
    "demand_history": _schema(("date", DT), ("product_id", S), ("location", S), ("demand_units", L), ("provenance", S)),
    "inventory_snapshot": _schema(("snapshot_date", DT), ("product_id", S), ("location", S), ("on_hand_units", L),
                                  ("reserved_units", L), ("safety_stock_units", L), ("reorder_point_units", L), ("provenance", S)),
    "supplier_master": _schema(("supplier_id", S), ("supplier_name", S), ("product_id", S), ("country", S), ("origin_city", S),
                               ("destination_port", S), ("contract_lead_time_days", I), ("monthly_capacity_units", L),
                               ("unit_cost_inr", D), ("declared_reliability", D), ("is_preferred", B), ("provenance", S)),
    "purchase_orders": _schema(("po_id", S), ("supplier_id", S), ("product_id", S), ("location", S), ("order_date", DT),
                               ("promised_date", DT), ("eta_date", DT), ("received_date", DT), ("quantity_units", L),
                               ("status", S), ("destination_port", S), ("provenance", S)),
    "port_status": _schema(("date", DT), ("port", S), ("congestion_level", S), ("vessel_delay_hours", D),
                           ("container_dwell_days", D), ("weather_condition", S), ("port_status", S), ("provenance", S)),
    "weather_daily": _schema(("date", DT), ("location", S), ("rainfall_mm", D), ("temp_max_c", D), ("wind_speed_kmh", D),
                             ("flood_alert", I), ("cyclone_alert", I), ("is_forecast", I), ("provenance", S)),
}
KEYS = {"product_master": ["product_id"], "demand_history": ["date", "product_id", "location"],
        "inventory_snapshot": ["snapshot_date", "product_id", "location"], "supplier_master": ["supplier_id", "product_id"],
        "purchase_orders": ["po_id"], "port_status": ["date", "port"], "weather_daily": ["date", "location"]}


def standard_location(col):
    """Map known spellings to one name; unknown values are trimmed and kept as they are."""
    low = F.lower(F.trim(col))
    expr = None
    for alias, std in LOCATION_ALIASES.items():
        expr = F.when(low == alias, F.lit(std)) if expr is None else expr.when(low == alias, F.lit(std))
    return F.when(F.trim(col) == "", F.lit(None)).otherwise(expr.otherwise(F.trim(col)))


def _read_csv(spark: SparkSession, root: Path, name: str) -> DataFrame:
    return (spark.read.schema(CSV_SCHEMAS[name]).option("header", True).option("mode", "PERMISSIVE")
            .option("columnNameOfCorruptRecord", CORRUPT).option("nullValue", "").option("dateFormat", "yyyy-MM-dd")
            .csv(str(Path(root) / f"{name}.csv")).cache())


def _split(df: DataFrame, rules: list[tuple]) -> tuple[DataFrame, DataFrame]:
    """rules: list of (condition_that_must_hold, reason). The first failed rule names the row's reason."""
    reason = None
    for ok, why in rules:
        bad = ~F.coalesce(ok, F.lit(False))
        reason = F.when(bad, F.lit(why)) if reason is None else reason.when(bad, F.lit(why))
    tagged = df.withColumn("reject_reason", reason.otherwise(F.lit(None)))
    return tagged.filter(F.col("reject_reason").isNull()).drop("reject_reason"), tagged.filter(F.col("reject_reason").isNotNull())


def _nonneg(*cols):
    cond = F.lit(True)
    for c in cols:
        cond = cond & (F.col(c) >= 0)
    return cond


def _base_rules(name: str) -> list[tuple]:
    rules = [(F.col(CORRUPT).isNull(), "malformed line or wrong type")]
    rules += [(F.col(k).isNotNull(), f"missing key {k}") for k in KEYS[name]]
    rules.append((F.col("provenance").isin(PROVENANCES), "provenance missing or unknown"))
    return rules


def _write(df: DataFrame, root: Path, name: str) -> int:
    df.write.mode("overwrite").parquet(str(root / name))
    return df.count()


def _fk(df: DataFrame, ref: DataFrame, col: str, ref_col: str, reason: str) -> tuple[DataFrame, DataFrame]:
    keys = ref.select(F.col(ref_col).alias("_k")).distinct()
    good = df.join(keys, df[col] == keys["_k"], "left_semi")
    bad = df.join(keys, df[col] == keys["_k"], "left_anti").withColumn("reject_reason", F.lit(reason))
    return good, bad


def build_oem_silver(spark: SparkSession, synthetic_dir: Path, silver_dir: Path, landing_dir: Path | None = None) -> dict:
    silver_dir = Path(silver_dir)
    silver_dir.mkdir(parents=True, exist_ok=True)
    counts: dict[str, int] = {}
    q: dict[str, list[DataFrame]] = {}

    def keep(name, good, *bad):
        q.setdefault(name, []).extend(bad)
        return good

    # product master ------------------------------------------------------------------
    pm = _read_csv(spark, synthetic_dir, "product_master").withColumn("plant_location", standard_location(F.col("plant_location")))
    pm, bad = _split(pm, _base_rules("product_master") + [(F.col("unit_cost_inr") >= 0, "negative unit cost")])
    pm, dup = _quarantine_duplicates(pm.drop(CORRUPT), KEYS["product_master"])
    pm = keep("product_master", pm, bad.drop(CORRUPT), dup)

    # demand ----------------------------------------------------------------------------
    dm = _read_csv(spark, synthetic_dir, "demand_history").withColumn("location", standard_location(F.col("location")))
    dm, bad = _split(dm, _base_rules("demand_history") + [(_nonneg("demand_units"), "negative or missing demand")])
    dm, fk = _fk(dm.drop(CORRUPT), pm, "product_id", "product_id", "unknown product_id")
    dm, dup = _quarantine_duplicates(dm, KEYS["demand_history"])
    dm = keep("demand_history", dm, bad.drop(CORRUPT), fk, dup)

    # inventory ---------------------------------------------------------------------------
    inv = _read_csv(spark, synthetic_dir, "inventory_snapshot").withColumn("location", standard_location(F.col("location")))
    inv, bad = _split(inv, _base_rules("inventory_snapshot") + [
        (_nonneg("on_hand_units", "reserved_units", "safety_stock_units", "reorder_point_units"), "negative or missing stock"),
        (F.col("reserved_units") <= F.col("on_hand_units"), "reserved above on hand")])
    inv, fk = _fk(inv.drop(CORRUPT), pm, "product_id", "product_id", "unknown product_id")
    inv, dup = _quarantine_duplicates(inv, KEYS["inventory_snapshot"])
    inv = keep("inventory_snapshot", inv, bad.drop(CORRUPT), fk, dup)

    # suppliers -------------------------------------------------------------------------------
    sm = (_read_csv(spark, synthetic_dir, "supplier_master")
          .withColumn("destination_port", standard_location(F.col("destination_port"))))
    sm, bad = _split(sm, _base_rules("supplier_master") + [
        (_nonneg("contract_lead_time_days", "monthly_capacity_units", "unit_cost_inr"), "negative or missing supplier value"),
        (F.col("declared_reliability").between(0, 1), "reliability outside 0-1")])
    sm, fk = _fk(sm.drop(CORRUPT), pm, "product_id", "product_id", "unknown product_id")
    sm, dup = _quarantine_duplicates(sm, KEYS["supplier_master"])
    sm = keep("supplier_master", sm, bad.drop(CORRUPT), fk, dup)

    # purchase orders and shipments --------------------------------------------------------------
    po = (_read_csv(spark, synthetic_dir, "purchase_orders").withColumn("location", standard_location(F.col("location")))
          .withColumn("destination_port", standard_location(F.col("destination_port"))))
    po, bad = _split(po, _base_rules("purchase_orders") + [
        (F.col("quantity_units") > 0, "quantity must be positive"),
        (F.col("status").isin(PO_STATUSES), "unknown status"),
        (F.col("eta_date") >= F.col("order_date"), "ETA before order date"),
        (F.when(F.col("status") == "received", F.col("received_date").isNotNull()).otherwise(F.lit(True)), "received without date")])
    po, fk1 = _fk(po.drop(CORRUPT), pm, "product_id", "product_id", "unknown product_id")
    po, fk2 = _fk(po, sm, "supplier_id", "supplier_id", "unknown supplier_id")
    po, dup = _quarantine_duplicates(po, KEYS["purchase_orders"])
    po = keep("purchase_orders", po, bad.drop(CORRUPT), fk1, fk2, dup)

    # ports ---------------------------------------------------------------------------------------
    ps = _read_csv(spark, synthetic_dir, "port_status").withColumn("port", standard_location(F.col("port")))
    ps, bad = _split(ps, _base_rules("port_status") + [(_nonneg("vessel_delay_hours"), "negative delay")])
    ps, dup = _quarantine_duplicates(ps.drop(CORRUPT), KEYS["port_status"])
    ps = keep("port_status", ps, bad.drop(CORRUPT), dup)

    # weather: synthetic rows, replaced by real Open-Meteo rows where those exist -------------------
    wx = _read_csv(spark, synthetic_dir, "weather_daily").withColumn("location", standard_location(F.col("location")))
    wx, bad = _split(wx, _base_rules("weather_daily") + [(_nonneg("rainfall_mm"), "negative rainfall")])
    wx = wx.drop(CORRUPT).withColumn("source", F.lit("synthetic"))
    real = read_open_meteo(spark, landing_dir)
    if real is not None:
        wx = wx.join(real.select("date", "location"), ["date", "location"], "left_anti").unionByName(real)
    wx, dup = _quarantine_duplicates(wx, KEYS["weather_daily"])
    wx = keep("weather_daily", wx, bad.drop(CORRUPT), dup)

    tables = {"product_master": pm, "demand_daily": dm, "inventory_snapshot": inv, "supplier_master": sm,
              "purchase_orders": po, "port_status": ps, "weather_daily": wx}
    for name, df in tables.items():
        counts[f"silver_{name}"] = _write(df, silver_dir, f"silver_{name}")
    for name, frames in q.items():
        out = frames[0]
        for f in frames[1:]:
            out = out.unionByName(f, allowMissingColumns=True)
        counts[f"quarantine_oem_{name}"] = _write(out, silver_dir, f"quarantine_oem_{name}")

    news = read_news(spark, landing_dir)
    counts["silver_news_items"] = _write(news, silver_dir, "silver_news_items")
    ct = read_comtrade(spark, landing_dir)
    if ct is not None:
        counts["silver_comtrade_monthly"] = _write(ct, silver_dir, "silver_comtrade_monthly")
    return counts


# --- live-source readers (only run when the landing folder has the payloads) -------------------------
def _glob(landing_dir: Path | None, pattern: str) -> list[str]:
    if landing_dir is None or not Path(landing_dir).exists():
        return []
    return sorted(str(p) for p in Path(landing_dir).glob(pattern) if p.is_file())


def read_open_meteo(spark: SparkSession, landing_dir: Path | None) -> DataFrame | None:
    files = _glob(landing_dir, "bronze/open_meteo/ingest_date=*/run_id=*/location=*/forecast.json")
    if not files:
        return None
    raw = spark.read.option("multiLine", True).json(files)
    path = F.col("_metadata.file_path")
    d = raw.select(
        F.regexp_extract(path, r"location=([^/]+)/", 1).alias("location_raw"),
        F.to_date(F.regexp_extract(path, r"ingest_date=(\d{4}-\d{2}-\d{2})", 1)).alias("ingest_date"),
        F.regexp_extract(path, r"run_id=([^/]+)/", 1).alias("run_id"),
        F.explode(F.arrays_zip("daily.time", "daily.precipitation_sum", "daily.temperature_2m_max",
                               "daily.wind_speed_10m_max")).alias("z"))
    rows = d.select(
        F.to_date(F.col("z.time")).alias("date"), standard_location(F.col("location_raw")).alias("location"),
        F.col("z.precipitation_sum").cast(D).alias("rainfall_mm"), F.col("z.temperature_2m_max").cast(D).alias("temp_max_c"),
        F.col("z.wind_speed_10m_max").cast(D).alias("wind_speed_kmh"), F.lit(None).cast(I).alias("flood_alert"),
        F.lit(None).cast(I).alias("cyclone_alert"), (F.to_date(F.col("z.time")) > F.col("ingest_date")).cast(I).alias("is_forecast"),
        F.lit("real_public").alias("provenance"), F.lit("open_meteo").alias("source"), "ingest_date", "run_id")
    from pyspark.sql.window import Window
    w = Window.partitionBy("date", "location").orderBy(F.desc("ingest_date"), F.desc("run_id"))
    return rows.withColumn("_r", F.row_number().over(w)).filter("_r = 1").drop("_r", "ingest_date", "run_id")


NEWS_SCHEMA = T.StructType([T.StructField("event_id", S), T.StructField("published_at", T.TimestampType()),
                            T.StructField("title", S), T.StructField("text", S), T.StructField("source", S),
                            T.StructField("url", S), T.StructField("provenance", S)])


def read_news(spark: SparkSession, landing_dir: Path | None) -> DataFrame:
    """News items from GDELT Bronze payloads and from the Kafka consumer's JSONL batches, de-duplicated by event_id."""
    frames = []
    gfiles = _glob(landing_dir, "bronze/gdelt_doc/ingest_date=*/run_id=*/query=*/artlist.json")
    if gfiles:
        g = spark.read.option("multiLine", True).json(gfiles)
        if "articles" in g.columns:
            a = g.select(F.explode("articles").alias("a")).select("a.*")
            frames.append(a.select(
                F.substring(F.sha2(F.col("url"), 256), 1, 32).alias("event_id"),
                F.to_timestamp(F.col("seendate"), "yyyyMMdd'T'HHmmss'Z'").alias("published_at"),
                F.col("title"), F.lit("").alias("text"), F.concat(F.lit("gdelt:"), F.coalesce(F.col("domain"), F.lit(""))).alias("source"),
                F.col("url"), F.lit("real_public").alias("provenance")))
    sfiles = _glob(landing_dir, "bronze/news_stream/**/*.jsonl")
    if sfiles:
        env = spark.read.schema(T.StructType([
            T.StructField("event_id", S), T.StructField("event_type", S), T.StructField("source", S),
            T.StructField("payload", T.StructType([T.StructField("id", S), T.StructField("published_at", S),
                                                   T.StructField("title", S), T.StructField("text", S),
                                                   T.StructField("source", S), T.StructField("url", S)]))])).json(sfiles)
        env = env.filter(F.col("event_type") == "news_item")
        src = F.coalesce(F.col("payload.source"), F.col("source"))
        frames.append(env.select(
            "event_id", F.to_timestamp(F.col("payload.published_at")).alias("published_at"), F.col("payload.title").alias("title"),
            F.coalesce(F.col("payload.text"), F.lit("")).alias("text"), src.alias("source"), F.col("payload.url").alias("url"),
            F.when(F.lower(src).contains("synthetic"), F.lit("synthetic_demo")).otherwise(F.lit("real_public")).alias("provenance")))
    if not frames:
        return spark.createDataFrame([], NEWS_SCHEMA)
    out = frames[0]
    for f in frames[1:]:
        out = out.unionByName(f)
    return out.filter(F.col("event_id").isNotNull() & F.col("published_at").isNotNull()).dropDuplicates(["event_id"])


def read_comtrade(spark: SparkSession, landing_dir: Path | None) -> DataFrame | None:
    files = _glob(landing_dir, "bronze/comtrade/ingest_date=*/run_id=*/hs=*/period=*/*.json")
    if not files:
        return None
    raw = spark.read.option("multiLine", True).json(files)
    if "data" not in raw.columns:
        return None
    rows = raw.select(F.to_date(F.regexp_extract(F.col("_metadata.file_path"), r"ingest_date=(\d{4}-\d{2}-\d{2})", 1)).alias("ingest_date"),
                      F.explode("data").alias("r")).select("ingest_date", "r.*")
    want = {"period": S, "cmdCode": S, "partnerCode": L, "partnerDesc": S, "primaryValue": D, "qty": D, "netWgt": D, "qtyUnitAbbr": S}
    sel = [F.col(c).cast(t).alias(c) if c in rows.columns else F.lit(None).cast(t).alias(c) for c, t in want.items()]
    from pyspark.sql.window import Window
    out = rows.select("ingest_date", *sel)
    w = Window.partitionBy("period", "cmdCode", "partnerCode").orderBy(F.desc("ingest_date"))
    return (out.withColumn("_r", F.row_number().over(w)).filter("_r = 1").drop("_r")
               .withColumn("provenance", F.lit("real_public")))
