"""Bronze -> Silver for UN_TRADE_BIG_DATA with Spark in local mode (the two Databricks notebooks, ported).

  01_bronze_ingestion.py    CSV with header + inferred schema, plus _ingested_at, _source_file, _source_path
  02_silver_transformation  trim strings ('' -> null), drop exact duplicates, normalise stockout_flag, table
                            casts (dates, integers, decimals), add _silver_processed_at, fail on an empty table

Differences from the notebooks, on purpose:
  * Parquet files instead of Delta tables; the Glue Data Catalog replaces Unity Catalog.
  * ev_registrations and tradestat are built (the notebook validated them but never created them).
  * Two more tables: comtrade_trade (the bulk CSVs, snake_case columns, typed) and procurement_shipments
    (the Kafka stream of this run, de-duplicated by event id). comtrade_api_usa is built when the
    Comtrade Lambda has written processed CSVs.

Input: a local copy of s3://<bucket>/bronze/untrade/ (landing) and of this run's stream objects.
Output: one Parquet folder per table under out_dir, plus a report dict (rows, columns, checks).
"""
from __future__ import annotations

import re
from datetime import datetime, timezone
from pathlib import Path

ORIGIN = {  # shown in the Glue catalog; synthetic data is never presented as company data
    "ev_registrations": "public: VAHAN EV registrations by maker and RTO (Government of India)",
    "tradestat": "public: TradeStat import tables (Government of India)",
    "comtrade_trade": "public: UN Comtrade bulk download",
    "comtrade_api_usa": "public: UN Comtrade preview API (USA, electronics HS codes)",
    "procurement_shipments": "SYNTHETIC: vendor procurement benchmark, streamed through Kafka",
}
SYNTHETIC_TABLES = ["product_master", "supplier_master", "plant_master", "bill_of_materials", "production_plan",
                    "demand_history", "inventory_snapshot", "trade_dependency", "shipment_events", "disruption_events"]
for _t in SYNTHETIC_TABLES:
    ORIGIN[_t] = "SYNTHETIC: generated OEM table (not real company data)"

# table -> (date columns, bigint columns, double columns, int columns)   [02_silver_transformation.py]
CASTS = {
    "inventory_snapshot": (["snapshot_date"], ["on_hand_units", "reserved_units", "in_transit_units", "safety_stock_units",
                                               "reorder_point_units", "available_units"], ["inventory_coverage_days"], []),
    "plant_master": ([], [], ["monthly_production_capacity", "daily_production_capacity"], []),
    "product_master": ([], [], ["criticality_score", "unit_cost_inr"], ["component_qty_per_vehicle"]),
    "production_plan": (["date"], ["planned_production_units", "actual_production_units"], [], []),
    "shipment_events": (["shipment_date", "expected_arrival_date", "actual_arrival_date"],
                        ["quantity_units", "delay_hours", "planned_lead_time_days"], ["logistics_cost_inr", "shipment_value_inr"], []),
    "supplier_master": ([], ["lead_time_days", "capacity_per_month", "minimum_order_qty", "payment_terms_days"],
                        ["lead_time_std_days", "unit_cost_inr", "reliability_score"], []),
    "ev_registrations": ([], ["registrations"], [], ["year"]),
    "tradestat": ([], [], ["value_prev_musd", "value_latest_musd", "value_growth_pct", "qty_prev", "qty_latest",
                           "qty_growth_pct"], ["sno"]),
    "procurement_shipments": (["arrival_date", "departure_date", "award_date"],
                              ["source_row_number", "container_count", "pallet_count", "unit_count", "transit_days",
                               "estimated_lead_time_days", "fiscal_year"],
                              ["weight_kg", "gross_weight_kg", "declared_value_usd", "estimated_freight_usd",
                               "estimated_insurance_usd", "invoice_value_usd", "obligation_amount"], []),
}

COMTRADE_TYPES = {
    "bigint": ["ref_period_id"],
    "int": ["ref_year", "ref_month", "reporter_code", "partner_code", "partner2_code", "aggr_level", "qty_unit_code",
            "alt_qty_unit_code", "mot_code", "legacy_estimation_flag"],
    "double": ["qty", "alt_qty", "net_wgt", "gross_wgt", "cifvalue", "fobvalue", "primary_value"],
    "boolean": ["is_original_classification", "is_leaf", "is_qty_estimated", "is_alt_qty_estimated", "is_net_wgt_estimated",
                "is_gross_wgt_estimated", "is_reported", "is_aggregate"],
}


def snake(name: str) -> str:
    """typeCode -> type_code, partner2ISO -> partner2_iso, cifvalue -> cifvalue."""
    s = re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", name.strip())
    s = re.sub(r"([A-Z]+)([A-Z][a-z])", r"\1_\2", s)
    return re.sub(r"[^0-9a-zA-Z]+", "_", s).strip("_").lower()


def unique_snake(columns: list[str]) -> dict[str, str]:
    """snake_case names that stay unique. The Comtrade Lambda writes both the API's partnerISO and its own
    partner_iso; a camelCase name that collides keeps its origin visible as <name>_api."""
    out, used = {}, set()
    plain = [c for c in columns if snake(c) == c]       # names already in snake_case keep them
    for c in plain + [c for c in columns if c not in plain]:
        n = snake(c)
        if n in used:
            n = f"{n}_api" if c != n else f"{n}_2"
            while n in used:
                n += "_"
        used.add(n)
        out[c] = n
    return out


# ------------------------------------------------------------------ notebook helpers
def with_bronze_metadata(df, s3_folder: str, ingested_at: str):
    from pyspark.sql import functions as F
    return (df.withColumn("_ingested_at", F.lit(ingested_at).cast("timestamp"))
              .withColumn("_source_file", F.col("_metadata.file_name"))
              .withColumn("_source_path", F.concat(F.lit(s3_folder.rstrip("/") + "/"), F.col("_metadata.file_name"))))


def clean_strings(df):
    from pyspark.sql import functions as F
    from pyspark.sql.types import StringType
    for f in df.schema.fields:
        if isinstance(f.dataType, StringType) and not f.name.startswith("_"):
            c = F.trim(F.col(f.name))
            df = df.withColumn(f.name, F.when(c == "", F.lit(None)).otherwise(c))
    return df


def normalise_flag(df, column: str):
    from pyspark.sql import functions as F
    if column not in df.columns:
        return df
    v = F.lower(F.trim(F.col(column).cast("string")))
    return df.withColumn(column, F.when(v.isin("true", "1", "yes", "y"), F.lit(True))
                         .when(v.isin("false", "0", "no", "n"), F.lit(False)).otherwise(F.lit(None).cast("boolean")))


def apply_casts(df, table: str):
    from pyspark.sql import functions as F
    dates, bigints, doubles, ints = CASTS.get(table, ([], [], [], []))
    for c in dates:
        if c in df.columns:
            df = df.withColumn(c, F.to_date(F.col(c).cast("string")))
    for cols, t in ((bigints, "bigint"), (doubles, "double"), (ints, "int")):
        for c in cols:
            if c in df.columns:
                df = df.withColumn(c, F.col(c).cast(t))
    return df


def silver(df, table: str, data_cols: list[str] | None = None):
    """Generic silver step: cleaned strings, typed columns, exact duplicates removed (on the data columns,
    so the same row in two files counts once), flag columns as booleans, processing timestamp."""
    from pyspark.sql import functions as F
    df = apply_casts(clean_strings(df), table)
    df = df.dropDuplicates(data_cols or [c for c in df.columns if not c.startswith("_")])
    for flag in ("stockout_flag", "single_source_flag", "china_plus_one_flag", "synthetic_record_flag"):
        df = normalise_flag(df, flag)
    return df.withColumn("_silver_processed_at", F.current_timestamp())


# ------------------------------------------------------------------ readers
def read_csv(spark, paths: list[str], infer: bool = True):
    return (spark.read.option("header", "true").option("inferSchema", str(infer).lower()).option("mode", "PERMISSIVE")
            .option("multiLine", "true").option("escape", '"').csv(paths))


def _files(folder: Path, pattern: str) -> list[str]:
    return sorted(str(p) for p in Path(folder).glob(pattern) if p.is_file())


def build_tables(spark, landing: Path, stream_dir: Path | None, bucket: str, run_id: str) -> dict:
    """Return {table: DataFrame}. landing = local copy of bronze/untrade/."""
    from pyspark.sql import functions as F
    landing = Path(landing)
    s3 = f"s3://{bucket}/bronze/untrade"
    now = datetime.now(timezone.utc).isoformat(timespec="seconds")
    out = {}

    # 01 bronze ingestion of the government files, then silver
    gov = landing / "government" / "processed"
    ev = _files(gov, "ev_registrations_*.csv.gz")
    if ev:
        out["ev_registrations"] = silver(with_bronze_metadata(read_csv(spark, ev), f"{s3}/government/processed", now),
                                         "ev_registrations")
    ts = _files(gov, "tradestat_*.csv.gz")
    if ts:
        df = with_bronze_metadata(read_csv(spark, ts), f"{s3}/government/processed", now)
        df = df.withColumn("source_table", F.regexp_extract(F.col("_source_file"), r"tradestat_([A-Za-z0-9]+)", 1))
        out["tradestat"] = silver(df, "tradestat")

    # synthetic OEM tables (generic + table-specific notebook rules)
    for t in SYNTHETIC_TABLES:
        f = _files(landing / "synthetic", f"{t}.csv.gz")
        if f:
            out[t] = silver(with_bronze_metadata(read_csv(spark, f), f"{s3}/synthetic", now), t)

    # UN Comtrade bulk CSVs: strings first, then explicit types (HS codes keep leading zeros)
    ct = _files(landing / "comtrade_bulk", "*.csv.gz")
    if ct:
        df = read_csv(spark, ct, infer=False)
        names = unique_snake(df.columns)
        df = with_bronze_metadata(df, f"{s3}/comtrade_bulk", now).withColumnsRenamed(names)
        data_cols = list(names.values())
        df = clean_strings(df)
        for t, cols in COMTRADE_TYPES.items():
            for c in cols:
                if c in df.columns:
                    df = normalise_flag(df, c) if t == "boolean" else df.withColumn(c, F.col(c).cast(t))
        out["comtrade_trade"] = df.dropDuplicates(data_cols).withColumn("_silver_processed_at", F.current_timestamp())

    # Comtrade preview API (written by the Lambda), when present
    api = sorted(str(p) for p in (landing / "comtrade_api").rglob("*.csv") if "processed" in p.parts)
    if api:
        df = read_csv(spark, api)
        names = unique_snake(df.columns)
        df = with_bronze_metadata(df, f"{s3}/comtrade_api", now).withColumnsRenamed(names)
        out["comtrade_api_usa"] = silver(df, "comtrade_api_usa")

    # Kafka stream of this run
    if stream_dir is not None and any(Path(stream_dir).rglob("*.jsonl*")):
        out["procurement_shipments"] = procurement_from_stream(spark, Path(stream_dir), landing, run_id, bucket)
    return out


def procurement_from_stream(spark, stream_dir: Path, landing: Path, run_id: str, bucket: str):
    from pyspark.sql import functions as F
    from pyspark.sql.types import LongType, StringType, StructField, StructType
    import csv
    import gzip
    with gzip.open(landing / "procurement" / "procurement_source.csv.gz", "rt", encoding="utf-8-sig", newline="") as fh:
        cols = next(csv.reader(fh))
    schema = StructType([StructField("event_id", StringType()), StructField("event_type", StringType()),
                         StructField("source", StringType()), StructField("run_id", StringType()),
                         StructField("seq", LongType()),
                         StructField("payload", StructType([StructField(c, StringType()) for c in cols]))])
    files = sorted(str(p) for p in Path(stream_dir).rglob("*.jsonl*"))
    raw = spark.read.schema(schema).json(files)
    raw = raw.withColumn("_source_path", F.concat(
        F.lit(f"s3://{bucket}/bronze/untrade/procurement_stream/run_id={run_id}/"),
        F.regexp_extract(F.col("_metadata.file_path"), r"(ingest_date=[^/]+/[^/]+)$", 1)))
    df = (raw.filter((F.col("run_id") == run_id) & F.col("event_id").isNotNull())
             .dropDuplicates(["event_id"])
             .select("payload.*", F.col("event_id").alias("_event_id"), F.col("seq").alias("_stream_seq"),
                     F.col("run_id").alias("_stream_run_id"), "_source_path"))
    df = apply_casts(clean_strings(df), "procurement_shipments")
    df = df.withColumn("record_created_at", F.to_timestamp("record_created_at"))
    for flag in ("single_source_flag", "china_plus_one_flag", "synthetic_record_flag"):
        df = normalise_flag(df, flag)
    return df.withColumn("_silver_processed_at", F.current_timestamp())


# ------------------------------------------------------------------ checks (notebook section 16) and write
def checks(tables: dict) -> dict:
    from pyspark.sql import functions as F
    out = {}
    inv = tables.get("inventory_snapshot")
    if inv is not None and "available_units" in inv.columns:
        out["inventory_negative_available_rows"] = inv.filter(F.col("available_units") < 0).count()
    prod = tables.get("production_plan")
    if prod is not None and {"planned_production_units", "actual_production_units"} <= set(prod.columns):
        out["production_actual_above_planned_rows"] = prod.filter(F.col("actual_production_units") > F.col("planned_production_units")).count()
    sh = tables.get("shipment_events")
    if sh is not None and "quantity_units" in sh.columns:
        out["shipment_non_positive_quantity_rows"] = sh.filter(F.col("quantity_units") <= 0).count()
    pr = tables.get("procurement_shipments")
    if pr is not None:
        out["procurement_null_shipment_id_rows"] = pr.filter(F.col("shipment_id").isNull()).count()
        out["procurement_non_synthetic_flag_rows"] = pr.filter(~F.coalesce(F.col("synthetic_record_flag"), F.lit(False))).count()
    return out


def write_tables(tables: dict, out_dir: Path) -> dict:
    """Write each table as Parquet; an empty table stops the run (notebook rule)."""
    import shutil
    out_dir = Path(out_dir)
    if out_dir.exists():
        shutil.rmtree(out_dir)
    out_dir.mkdir(parents=True)
    report = {}
    for name, df in tables.items():
        df = df.cache()
        n = df.count()
        if n == 0:
            raise ValueError(f"Silver table {name} contains zero rows")
        parts = max(1, min(8, n // 250_000 + 1))
        df.coalesce(parts).write.mode("overwrite").parquet(str(out_dir / name))
        report[name] = {"rows": n, "columns": len(df.columns), "origin": ORIGIN.get(name, "")}
        df.unpersist()
    return report
