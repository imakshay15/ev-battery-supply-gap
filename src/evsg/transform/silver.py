"""Silver layer (PySpark): typed, de-duplicated, and checked tables.

Rules
  * Every table is read with an explicit schema. If a file changes its column
    types, the job fails loudly instead of guessing.
  * A row that breaks a rule is NOT dropped silently. It goes to a quarantine
    table with a reject reason, and a validation check fails if any row is there.
  * Spark 4 runs in ANSI mode, so unsafe casts raise errors. We use try_* functions
    where a bad value should become null instead.
"""
from __future__ import annotations

from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql.window import Window

_L, _S = T.LongType(), T.StringType()
_D = T.DoubleType()

SCHEMAS = {
    "vahan_maker_state_long": T.StructType([
        T.StructField("year", _L), T.StructField("maker", _S), T.StructField("state", _S),
        T.StructField("registrations", _L), T.StructField("source_file", _S), T.StructField("source_row", _L),
    ]),
    "vahan_maker_totals": T.StructType([
        T.StructField("year", _L), T.StructField("maker", _S), T.StructField("reported_total", _L),
        T.StructField("source_file", _S), T.StructField("source_row", _L),
    ]),
    "vahan_category_state": T.StructType([
        T.StructField("category", _S), T.StructField("state", _S),
        T.StructField("value_raw", _S), T.StructField("source_file", _S),
    ]),
    "tradestat_monthly": T.StructType([
        T.StructField("country", _S), T.StructField("commodity", _S), T.StructField("year", _L),
        T.StructField("month_text", _S), T.StructField("inr_cr", _D), T.StructField("usd_m", _D),
        T.StructField("report_generated_on", _S), T.StructField("period_text", _S),
        T.StructField("source_file", _S), T.StructField("source_row", _L),
    ]),
}

MONTHS = ["jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec"]
_NOISE_WORDS = r"\b(PVT|PRIVATE|LTD|LIMITED|LLP|CO|COMPANY|INDIA|INDUSTRIES)\b"


def _read(spark: SparkSession, bronze: Path, name: str) -> DataFrame:
    return spark.read.schema(SCHEMAS[name]).parquet(str(bronze / name))


def _split(df: DataFrame, ok, reason: str) -> tuple[DataFrame, DataFrame]:
    """Return (valid rows, quarantined rows). A null test result counts as a failure."""
    ok = F.coalesce(ok, F.lit(False))
    return df.filter(ok), df.filter(~ok).withColumn("reject_reason", F.lit(reason))


def _quarantine_duplicates(df: DataFrame, key: list[str]) -> tuple[DataFrame, DataFrame]:
    """Exact duplicates are dropped. Rows that share a key but differ are quarantined."""
    df = df.dropDuplicates()
    w = F.count(F.lit(1)).over(Window.partitionBy(*key))
    counted = df.withColumn("_n", w)
    return (
        counted.filter(F.col("_n") == 1).drop("_n"),
        counted.filter(F.col("_n") > 1).drop("_n").withColumn("reject_reason", F.lit("conflicting duplicate key")),
    )


def _maker_key(col):
    cleaned = F.regexp_replace(F.upper(col), r"[^A-Z0-9 ]", " ")
    cleaned = F.regexp_replace(cleaned, _NOISE_WORDS, " ")
    return F.trim(F.regexp_replace(cleaned, r"\s+", " "))


def _write(df: DataFrame, root: Path, name: str) -> int:
    df.write.mode("overwrite").parquet(str(root / name))
    return df.count()


def build_silver(spark: SparkSession, bronze_dir: Path, silver_dir: Path) -> dict:
    bronze_dir, silver_dir = Path(bronze_dir), Path(silver_dir)
    silver_dir.mkdir(parents=True, exist_ok=True)
    counts: dict[str, int] = {}

    # 1. maker x state cells ------------------------------------------------
    cells = _read(spark, bronze_dir, "vahan_maker_state_long").withColumn("maker", F.trim("maker"))
    cells, bad_a = _split(cells, (F.col("registrations") >= 0) & F.col("year").isNotNull(), "null or negative registrations")
    cells, bad_b = _quarantine_duplicates(cells, ["year", "maker", "state"])
    cells = cells.withColumn("maker_key", _maker_key(F.col("maker")))
    counts["silver_vahan_maker_state"] = _write(cells, silver_dir, "silver_vahan_maker_state")
    counts["quarantine_vahan_maker_state"] = _write(bad_a.unionByName(bad_b), silver_dir, "quarantine_vahan_maker_state")

    # 2. reported maker totals ---------------------------------------------
    totals = _read(spark, bronze_dir, "vahan_maker_totals").withColumn("maker", F.trim("maker"))
    totals, bad_a = _split(totals, F.col("reported_total") >= 0, "null or negative total")
    totals, bad_b = _quarantine_duplicates(totals, ["year", "maker"])
    counts["silver_vahan_maker_totals"] = _write(totals, silver_dir, "silver_vahan_maker_totals")
    counts["quarantine_vahan_maker_totals"] = _write(bad_a.unionByName(bad_b), silver_dir, "quarantine_vahan_maker_totals")

    # 3. vehicle category x state (values arrive as text with commas) -------
    cat = _read(spark, bronze_dir, "vahan_category_state").withColumn(
        "registrations", F.regexp_replace(F.trim("value_raw"), ",", "").try_cast("long")
    )
    cat, bad = _split(cat, F.col("registrations") >= 0, "unparseable or negative value")
    cat = (
        cat.drop("value_raw")
        .withColumn("is_total_row", F.col("category") == "Total")
        .withColumn("is_total_col", F.col("state") == "Total")
    )
    counts["silver_vahan_category_state"] = _write(cat, silver_dir, "silver_vahan_category_state")
    counts["quarantine_vahan_category_state"] = _write(bad, silver_dir, "quarantine_vahan_category_state")

    # 4. TradeStat monthly import values ------------------------------------
    ts = _read(spark, bronze_dir, "tradestat_monthly")
    month_no = F.coalesce(*[F.when(F.lower(F.trim("month_text")) == m, F.lit(i + 1)) for i, m in enumerate(MONTHS)])
    ts = ts.withColumn("month", month_no.cast("int"))
    ts, bad_a = _split(ts, F.col("month").isNotNull() & (F.col("usd_m") >= 0) & (F.col("inr_cr") >= 0), "bad month or negative value")
    ts, bad_b = _quarantine_duplicates(ts, ["country", "year", "month"])
    ts = ts.withColumn("month_start", F.make_date(F.col("year").cast("int"), F.col("month"), F.lit(1))).withColumn(
        "implied_inr_per_usd", F.try_divide(F.col("inr_cr") * 10, F.col("usd_m"))
    )
    counts["silver_tradestat_monthly"] = _write(ts, silver_dir, "silver_tradestat_monthly")
    counts["quarantine_tradestat_monthly"] = _write(bad_a.unionByName(bad_b), silver_dir, "quarantine_tradestat_monthly")
    return counts
