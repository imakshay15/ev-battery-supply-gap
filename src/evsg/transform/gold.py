"""Gold layer (PySpark): the small, decision-ready tables the tools and dashboard read.

Every table is built only from silver. No number is typed in by hand.
"""
from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window


def _save(df: DataFrame, gold_dir: Path, name: str) -> int:
    """Write Parquet (for Spark and Athena) and a CSV copy (easy to inspect and diff)."""
    df.coalesce(1).write.mode("overwrite").parquet(str(gold_dir / name))  # Gold tables are small: one file each
    pdf = df.toPandas()
    csv_dir = gold_dir / "_csv"
    csv_dir.mkdir(exist_ok=True)
    pdf.to_csv(csv_dir / f"{name}.csv", index=False)
    return len(pdf)


def build_gold(spark: SparkSession, silver_dir: Path, gold_dir: Path) -> dict:
    silver_dir, gold_dir = Path(silver_dir), Path(gold_dir)
    gold_dir.mkdir(parents=True, exist_ok=True)
    rd = lambda n: spark.read.parquet(str(silver_dir / n))  # noqa: E731
    cells, totals = rd("silver_vahan_maker_state"), rd("silver_vahan_maker_totals")
    cat, ts = rd("silver_vahan_category_state"), rd("silver_tradestat_monthly")
    counts: dict[str, int] = {}

    # --- demand context: VAHAN registrations (all EV types) ------------------
    by_year = (
        cells.groupBy("year").agg(F.sum("registrations").alias("registrations"))
        .join(totals.groupBy("year").agg(F.countDistinct("maker").alias("makers_listed")), "year")
    )
    w_year = Window.orderBy("year")
    by_year = by_year.withColumn("yoy_growth", F.col("registrations") / F.lag("registrations").over(w_year) - 1).orderBy("year")
    counts["gold_registrations_year"] = _save(by_year, gold_dir, "gold_registrations_year")

    by_state = cells.groupBy("year", "state").agg(F.sum("registrations").alias("registrations"))
    by_state = by_state.withColumn("share_of_year", F.col("registrations") / F.sum("registrations").over(Window.partitionBy("year")))
    counts["gold_registrations_state_year"] = _save(by_state.orderBy("year", F.desc("registrations")), gold_dir, "gold_registrations_state_year")

    by_maker = cells.groupBy("year", "maker").agg(F.sum("registrations").alias("registrations"))
    w_m = Window.partitionBy("year")
    by_maker = (
        by_maker.withColumn("share_of_year", F.col("registrations") / F.sum("registrations").over(w_m))
        .withColumn("rank_in_year", F.row_number().over(w_m.orderBy(F.desc("registrations"), "maker")))
    )
    counts["gold_registrations_maker_year"] = _save(by_maker.orderBy("year", "rank_in_year"), gold_dir, "gold_registrations_maker_year")

    cat_body = cat.filter(~F.col("is_total_row") & ~F.col("is_total_col"))
    cat_share = cat_body.groupBy("category").agg(F.sum("registrations").alias("registrations"))
    cat_share = cat_share.withColumn("share", F.col("registrations") / F.sum("registrations").over(Window.partitionBy()))
    counts["gold_category_share"] = _save(cat_share.orderBy(F.desc("registrations")), gold_dir, "gold_category_share")

    # --- supply side: battery import values by origin country ----------------
    imp_cy = ts.groupBy("country", "year").agg(
        F.sum("usd_m").alias("usd_m"), F.sum("inr_cr").alias("inr_cr"), F.count("*").alias("months_available")
    )
    counts["gold_import_country_year"] = _save(imp_cy.orderBy("year", F.desc("usd_m")), gold_dir, "gold_import_country_year")

    w_y = Window.partitionBy("year")
    ranked = imp_cy.withColumn("total_usd_m", F.sum("usd_m").over(w_y)).withColumn("share", F.col("usd_m") / F.col("total_usd_m"))
    ranked = ranked.withColumn("rank", F.row_number().over(w_y.orderBy(F.desc("usd_m"), "country")))
    conc = ranked.groupBy("year").agg(
        F.first("total_usd_m").alias("total_usd_m"),
        F.max(F.when(F.col("rank") == 1, F.col("country"))).alias("top_country"),
        F.max(F.when(F.col("rank") == 1, F.col("share"))).alias("top_share"),
        (F.sum(F.col("share") * F.col("share")) * 10000).alias("hhi"),
        F.countDistinct("country").alias("countries"),
        F.max("months_available").alias("months_available"),
    )
    counts["gold_import_concentration_year"] = _save(conc.orderBy("year"), gold_dir, "gold_import_concentration_year")

    # like-for-like: compare the same months in every year (months 1..M of the newest year)
    last = ts.agg(F.max("month_start")).first()[0]
    m_cut = last.month
    lfl = ts.filter(F.col("month") <= m_cut).groupBy("year").agg(
        F.sum("usd_m").alias("usd_m_same_months"), F.lit(m_cut).alias("through_month")
    )
    lfl = lfl.withColumn("yoy_growth", F.col("usd_m_same_months") / F.lag("usd_m_same_months").over(w_year) - 1)
    counts["gold_import_like_for_like"] = _save(lfl.orderBy("year"), gold_dir, "gold_import_like_for_like")

    monthly = ts.groupBy("month_start").agg(F.sum("usd_m").alias("total_usd_m"), F.countDistinct("country").alias("countries"))
    counts["gold_import_monthly_total"] = _save(monthly.orderBy("month_start"), gold_dir, "gold_import_monthly_total")

    gen = [r[0] for r in ts.select("report_generated_on").distinct().collect()]
    meta = {
        "built_at_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "data_as_of": {
            "tradestat_last_month": last.strftime("%Y-%m"),
            "tradestat_report_generated_on": max(gen),
            "vahan_years": [r[0] for r in by_year.select("year").collect()],
        },
        "commodity_label": ts.select("commodity").first()[0],
        "tables": counts,
    }
    (gold_dir / "_meta.json").write_text(json.dumps(meta, indent=2, default=str))
    return meta
