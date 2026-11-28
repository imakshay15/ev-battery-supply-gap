"""Validation checks for the OEM operational tables (synthetic demo or an OEM's own export).

Same severity rules as the public-data checks: an ERROR stops the pipeline before any Gold table
is written. IDs O01-O08 are documented in docs/METRICS.md.
"""
from __future__ import annotations

from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from evsg.validation.checks import CheckResult, _ok

OEM_TABLES = ["silver_product_master", "silver_demand_daily", "silver_inventory_snapshot", "silver_supplier_master",
              "silver_purchase_orders", "silver_port_status", "silver_weather_daily"]
KEYS = {"silver_demand_daily": ["date", "product_id", "location"], "silver_inventory_snapshot": ["snapshot_date", "product_id", "location"],
        "silver_supplier_master": ["supplier_id", "product_id"], "silver_purchase_orders": ["po_id"],
        "silver_product_master": ["product_id"], "silver_port_status": ["date", "port"], "silver_weather_daily": ["date", "location"]}


def run_oem_checks(spark: SparkSession, silver_dir: Path) -> list[CheckResult]:
    silver_dir = Path(silver_dir)
    rd = lambda n: spark.read.parquet(str(silver_dir / n))  # noqa: E731
    results: list[CheckResult] = []

    missing = [t for t in OEM_TABLES if not (silver_dir / t).exists()]
    if missing:
        return [_ok("O01", "OEM tables present, non-empty and provenance-stamped", "all present", f"missing {missing}", False)]
    t = {n: rd(n) for n in OEM_TABLES}

    # O01 every table has rows and every row says where it came from
    empty = [n for n, df in t.items() if df.limit(1).count() == 0]
    unstamped = {n: df.filter(F.col("provenance").isNull() | (F.col("provenance") == "")).count() for n, df in t.items()}
    unstamped = {k: v for k, v in unstamped.items() if v}
    results.append(_ok("O01", "OEM tables present, non-empty and provenance-stamped", "0 empty, 0 unstamped",
                       f"{len(empty)} empty, {sum(unstamped.values())} unstamped rows", not empty and not unstamped,
                       detail=f"empty={empty} unstamped={unstamped}" if (empty or unstamped) else ""))

    # O02 nothing quarantined
    q = {p.name: spark.read.parquet(str(p)).count() for p in sorted(silver_dir.glob("quarantine_oem_*"))}
    n_q = sum(q.values())
    results.append(_ok("O02", "No OEM rows in quarantine", "0 rows", f"{n_q} rows", n_q == 0,
                       detail=str({k: v for k, v in q.items() if v}) if n_q else ""))

    # O03 unique keys
    dups = {n: t[n].groupBy(*KEYS[n]).count().filter("count > 1").count() for n in OEM_TABLES}
    results.append(_ok("O03", "OEM unique keys", "0 duplicate keys", f"{sum(dups.values())} duplicate keys",
                       sum(dups.values()) == 0, detail=str({k: v for k, v in dups.items() if v})))

    # O04 referential integrity (checked again after silver, in case a table was replaced)
    pids = t["silver_product_master"].select("product_id")
    orphan = {n: t[n].join(pids, "product_id", "left_anti").count()
              for n in ("silver_demand_daily", "silver_inventory_snapshot", "silver_supplier_master", "silver_purchase_orders")}
    orphan["purchase_orders.supplier_id"] = t["silver_purchase_orders"].join(
        t["silver_supplier_master"].select("supplier_id").distinct(), "supplier_id", "left_anti").count()
    results.append(_ok("O04", "Every product and supplier id is known", "0 orphan rows", f"{sum(orphan.values())} orphan rows",
                       sum(orphan.values()) == 0, detail=str({k: v for k, v in orphan.items() if v})))

    # O05 stock arithmetic is possible
    inv = t["silver_inventory_snapshot"]
    bad_inv = inv.filter((F.col("reserved_units") > F.col("on_hand_units")) | (F.col("on_hand_units") < 0)).count()
    results.append(_ok("O05", "Inventory: reserved <= on hand, no negatives", "0 rows", f"{bad_inv} rows", bad_inv == 0))

    # O06 daily demand history has no missing days (forecasts need a regular series)
    dm = t["silver_demand_daily"]
    span = dm.groupBy("product_id", "location").agg(
        (F.datediff(F.max("date"), F.min("date")) + 1).alias("expected"), F.countDistinct("date").alias("got"))
    gaps = span.filter(F.col("expected") != F.col("got")).collect()
    results.append(_ok("O06", "Demand history has every day", "no missing days",
                       f"{sum(r['expected'] - r['got'] for r in gaps)} missing product-days", not gaps, "WARN",
                       detail="; ".join(f"{r['product_id']}@{r['location']}" for r in gaps)))

    # O07 demand and stock describe the same 'today'
    d_max = dm.agg(F.max("date")).first()[0]
    i_max = inv.agg(F.max("snapshot_date")).first()[0]
    results.append(_ok("O07", "Latest demand day equals latest stock snapshot day", str(i_max), str(d_max),
                       d_max == i_max, "WARN", detail="Coverage and gap use the latest snapshot; demand after it is ignored."))

    # O08 informational: products the tools will report as no_data
    no_stock = [r[0] for r in t["silver_product_master"].join(inv.select("product_id").distinct(), "product_id", "left_anti")
                .select("product_id").collect()]
    results.append(_ok("O08", "Products without an inventory snapshot (tools report no_data)", "informational",
                       f"{len(no_stock)}: {', '.join(sorted(no_stock)) or 'none'}", True, "INFO"))
    return results
