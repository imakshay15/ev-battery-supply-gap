"""Eurostat Comext: EU international trade in goods, every CN8 product x partner country, monthly (real, public data).

  python -m evsg.untrade.comext --months 12            # the 12 latest complete months
  python -m evsg.untrade.comext --periods 202501 202502

Runs on the EC2 host; the files go from Eurostat straight to S3 (nothing passes through a laptop).
Per month, one at a time so the disk never holds more than one month:
  1. download full_v2_YYYYMM.7z (~45 MB) from the Eurostat bulk download API; size checked against the
     Eurostat inventory                              -> s3 bronze/untrade/comext/raw/full_v2_YYYYMM.7z
  2. extract the one .dat file (comma-separated, ~400 MB)
                                                     -> s3 bronze/untrade/comext/extracted/period=YYYYMM/full_v2_YYYYMM.dat
  3. Spark: snake_case columns, typed values, HS6/HS4 codes for joins with Comtrade
                                                     -> s3 silver/untrade/comext_trade/period=YYYYMM/*.parquet
  4. marker                                          -> s3 metadata/untrade/comext/period=YYYYMM.json
A month with a marker is skipped on the next run (use --force to redo it). The Glue table comext_trade uses
partition projection on period, so new months are queryable without registering partitions.
Source: Eurostat, Comext database (https://ec.europa.eu/eurostat/web/international-trade-in-goods/database).
"""
from __future__ import annotations

import argparse
import csv
import io
import json
import logging
import os
import re
import shutil
import statistics
import subprocess
import sys
import time
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

from evsg import config
from evsg.aws_pipeline import hive_type, table_input
from evsg.storage import _sync_table

log = logging.getLogger("evsg.untrade.comext")

INVENTORY_URL = "https://ec.europa.eu/eurostat/api/dissemination/files/inventory?type=comext&lang=en"
FILE_URL = "https://ec.europa.eu/eurostat/api/dissemination/files?file=comext/COMEXT_DATA/PRODUCTS/{name}"
NAME_RE = re.compile(r"^COMEXT_DATA/PRODUCTS/(full_v2_(\d{4})(0[1-9]|1[0-2])\.7z)$")   # monthly files only
MEMBER_RE = re.compile(r"^full(_v2)?_\d{6}\.dat$")     # the full_v2_YYYYMM.7z archives hold full_YYYYMM.dat
RAW = "bronze/untrade/comext/raw"
EXTRACTED = "bronze/untrade/comext/extracted"
SILVER = "silver/untrade/comext_trade"
MARKERS = "metadata/untrade/comext"
TABLE = "comext_trade"
ORIGIN = "public: Eurostat Comext, EU trade in goods by CN8 product and partner (monthly bulk files)"
NUMERIC = ["value_eur", "value_nac", "quantity_kg", "quantity_suppl_unit"]
# older Comext column names -> the names used here
ALIASES = {"declarant": "reporter", "declarant_iso": "reporter_iso", "value_in_euros": "value_eur",
           "quantity_in_kg": "quantity_kg", "sup_quantity": "quantity_suppl_unit", "supp_unit": "suppl_unit",
           "stat_regime": "stat_procedure"}
USER_AGENT = "evsg-untrade/1.2 (EV supply-gap portfolio project; monthly bulk download)"


# ------------------------------------------------------------------ inventory and month choice
def parse_inventory(text: str) -> dict[str, dict]:
    """{'202508': {'name': 'full_v2_202508.7z', 'size': 44539166, 'date': '...'}} for the monthly full_v2 files."""
    out = {}
    for row in csv.DictReader(io.StringIO(text)):
        m = NAME_RE.match((row.get("NAME") or "").strip())
        if m and (row.get("SIZE") or "").strip().isdigit():
            out[m.group(2) + m.group(3)] = {"name": m.group(1), "size": int(row["SIZE"]), "date": row.get("DATE", "")}
    return out


def choose_periods(inv: dict, months: int, explicit: list[str] | None = None) -> tuple[list[str], list[str]]:
    """Explicit periods, or the latest `months` months whose file is not much smaller than usual (a month still
    being filled in by the member states, like the newest one, is about half the normal size). Returns
    (chosen, skipped_as_incomplete)."""
    if explicit:
        missing = [p for p in explicit if p not in inv]
        if missing:
            raise ValueError(f"not in the Eurostat inventory: {missing}")
        return sorted(explicit), []
    periods = sorted(inv)
    median = statistics.median(inv[p]["size"] for p in periods[-24:])
    complete = [p for p in periods if inv[p]["size"] >= 0.75 * median]
    skipped = [p for p in periods[-months:] if p not in complete]
    return complete[-months:], skipped


# ------------------------------------------------------------------ download and extract
def http_get(url: str, dest: Path, expected_size: int | None = None, attempts: int = 4, opener=urllib.request.urlopen) -> int:
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp = dest.with_name(dest.name + ".part")
    last = None
    for i in range(attempts):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
            with opener(req, timeout=120) as r, open(tmp, "wb") as fh:
                shutil.copyfileobj(r, fh, 1 << 20)
            size = tmp.stat().st_size
            if expected_size is not None and size != expected_size:
                raise IOError(f"got {size} bytes, the inventory says {expected_size}")
            tmp.replace(dest)
            return size
        except Exception as exc:  # noqa: BLE001
            last = exc
            time.sleep(min(60, 5 * 2 ** i))
    raise RuntimeError(f"download failed after {attempts} attempts: {url}: {last}")


def seven_zip() -> str:
    for exe in ("7z", "7za", "7zz"):
        if shutil.which(exe):
            return exe
    raise RuntimeError("7-Zip is not installed (the Docker image installs p7zip-full)")


def extract(archive: Path, out_dir: Path) -> Path:
    """Extract the single full_YYYYMM.dat (or full_v2_YYYYMM.dat) member. Anything else in the archive (other names, folders,
    more than one file) stops the run: nothing is written outside out_dir."""
    exe = seven_zip()
    listing = subprocess.run([exe, "l", "-slt", str(archive)], capture_output=True, text=True, check=True).stdout
    entries = listing.split("\n----------\n", 1)[-1].splitlines() if "\n----------\n" in listing else []
    paths = [line.split(" = ", 1)[1] for line in entries if line.startswith("Path = ")]
    sizes = [int(line.split(" = ", 1)[1] or 0) for line in entries if line.startswith("Size = ")]
    if len(paths) != 1 or not MEMBER_RE.match(paths[0]):
        raise RuntimeError(f"{archive.name}: expected one full_YYYYMM.dat, found {paths[:5]}")
    out_dir.mkdir(parents=True, exist_ok=True)
    target = out_dir / paths[0]
    with open(target, "wb") as fh:
        subprocess.run([exe, "e", "-so", str(archive), paths[0]], stdout=fh, stderr=subprocess.PIPE, check=True)
    if sizes and target.stat().st_size != sizes[0]:
        raise RuntimeError(f"{paths[0]}: extracted {target.stat().st_size} bytes, the archive lists {sizes[0]}")
    return target


# ------------------------------------------------------------------ Spark
def to_silver(spark, dat: Path, period: str, out_dir: Path) -> dict:
    """One month .dat -> Parquet. Returns rows, columns and checks."""
    from pyspark.sql import functions as F
    from evsg.untrade.spark_job import snake
    df = spark.read.option("header", "true").option("inferSchema", "false").option("mode", "PERMISSIVE").csv(str(dat))
    names = [ALIASES.get(snake(c), snake(c)) for c in df.columns]
    if len(set(names)) != len(names):
        raise RuntimeError(f"{dat.name}: duplicate column names after renaming: {names}")
    df = df.toDF(*names)
    cols = set(df.columns)
    if not {"reporter", "partner", "product_nc"} <= cols:
        raise RuntimeError(f"{dat.name}: unexpected header {list(df.columns)}")
    for c in df.columns:
        df = df.withColumn(c, F.trim(F.col(c)))
    for c in NUMERIC:
        if c in cols:
            df = df.withColumn(c, F.col(c).cast("double"))
    if "flow" in cols:
        df = df.withColumn("flow_desc", F.when(F.col("flow") == "1", "import").when(F.col("flow") == "2", "export"))
    df = (df.withColumn("product_hs6", F.substring("product_nc", 1, 6))
            .withColumn("product_hs4", F.substring("product_nc", 1, 4)))
    source_period = "period" in cols
    if source_period:   # the folder name carries the period (partition column); keep the source value as a check
        df = df.withColumnRenamed("period", "source_period")
    df = df.withColumn("_source_file", F.lit(dat.name)).withColumn("_silver_processed_at", F.current_timestamp())
    if out_dir.exists():
        shutil.rmtree(out_dir)
    df.write.parquet(str(out_dir))
    pq = spark.read.parquet(str(out_dir))       # counts from the written files (cheap, no cache of 400 MB of CSV)
    rows = pq.count()
    if rows == 0:
        raise RuntimeError(f"{dat.name}: no rows")
    checks = {}
    if source_period:
        checks["rows_with_other_period"] = pq.filter(F.col("source_period") != period).count()
    if "value_eur" in cols:
        checks["rows_without_value_eur"] = pq.filter(F.col("value_eur").isNull()).count()
    return {"rows": rows, "columns": len(pq.columns), "checks": checks}


def register_table(glue, database: str, bucket: str, sample_parquet: Path) -> str:
    import pyarrow.parquet as pq
    cols = [{"Name": f.name.lower(), "Type": hive_type(f.type)} for f in pq.read_schema(sample_parquet) if f.name.lower() != "period"]
    ti = table_input(TABLE, bucket, cols, location=f"s3://{bucket}/{SILVER}/",
                     description=f"UN_TRADE Silver table. Data origin: {ORIGIN}. Partitioned by period (YYYYMM).",
                     parameters={"evsg_registered_by": "evsg.untrade.comext", "evsg_data_origin": "public",
                                 "projection.enabled": "true", "projection.period.type": "date",
                                 "projection.period.format": "yyyyMM", "projection.period.range": "201801,NOW",
                                 "projection.period.interval": "1", "projection.period.interval.unit": "MONTHS",
                                 "storage.location.template": f"s3://{bucket}/{SILVER}/period=${{period}}/"})
    ti["PartitionKeys"] = [{"Name": "period", "Type": "string"}]
    try:
        glue.get_table(DatabaseName=database, Name=TABLE)
        glue.update_table(DatabaseName=database, TableInput=ti)
        return "updated"
    except glue.exceptions.EntityNotFoundException:
        glue.create_table(DatabaseName=database, TableInput=ti)
        return "created"


# ------------------------------------------------------------------ one run
def _exists(s3, bucket, key) -> int | None:
    try:
        return s3.head_object(Bucket=bucket, Key=key)["ContentLength"]
    except Exception:  # noqa: BLE001
        return None


def process_period(period: str, item: dict, bucket: str, work: Path, s3, spark, force: bool = False, http=http_get) -> dict:
    marker = f"{MARKERS}/period={period}.json"
    if not force and _exists(s3, bucket, marker) is not None:
        return {"period": period, "status": "already done"}
    t0 = time.monotonic()
    mdir = work / period
    if mdir.exists():
        shutil.rmtree(mdir)
    mdir.mkdir(parents=True)
    archive = mdir / item["name"]
    raw_key = f"{RAW}/{item['name']}"
    if _exists(s3, bucket, raw_key) == item["size"]:
        s3.download_file(bucket, raw_key, str(archive))
    else:
        http(FILE_URL.format(name=item["name"]), archive, item["size"])
        s3.upload_file(str(archive), bucket, raw_key)
    dat = extract(archive, mdir)
    s3.upload_file(str(dat), bucket, f"{EXTRACTED}/period={period}/{dat.name}")
    res = to_silver(spark, dat, period, mdir / "silver")
    published = _sync_table(s3, bucket, mdir / "silver", f"{SILVER}/period={period}")
    out = {"period": period, "status": "done", "archive_bytes": item["size"], "extracted_bytes": dat.stat().st_size,
           "parquet_bytes": sum(f["bytes"] for f in published), "eurostat_file_date": item["date"],
           "seconds": round(time.monotonic() - t0, 1), **res}
    sample = next((mdir / "silver").glob("*.parquet"))
    out["_sample"] = str(sample)
    s3.put_object(Bucket=bucket, Key=marker, Body=json.dumps({k: v for k, v in out.items() if k != "_sample"}, indent=1).encode())
    return out


def run(bucket: str, database: str, months: int = 12, periods: list[str] | None = None, work: Path | None = None,
        s3=None, glue=None, spark=None, force: bool = False, fetch_inventory=None, http=http_get) -> dict:
    import boto3
    s3 = s3 or boto3.client("s3")
    work = Path(work or config.LAKE_DIR / "untrade" / "comext")
    if fetch_inventory is None:
        def fetch_inventory():
            req = urllib.request.Request(INVENTORY_URL, headers={"User-Agent": USER_AGENT})
            with urllib.request.urlopen(req, timeout=120) as r:
                return r.read().decode("utf-8")
    inv = parse_inventory(fetch_inventory())
    if not inv:
        raise RuntimeError("the Eurostat inventory lists no full_v2 monthly files")
    chosen, incomplete = choose_periods(inv, months, periods)
    result = {"started_at_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"), "periods": chosen,
              "skipped_incomplete": incomplete, "months": []}
    if spark is None:
        from evsg.spark import get_spark
        spark = get_spark("untrade-comext", shuffle_partitions=8)
    sample = None
    for p in chosen:
        log.info("comext %s ...", p)
        r = process_period(p, inv[p], bucket, work, s3, spark, force, http)
        sample = r.pop("_sample", None) or sample
        if r["status"] == "done":
            glue = glue or boto3.client("glue")
            result["catalog"] = register_table(glue, database, bucket, Path(sample))
            shutil.rmtree(work / p, ignore_errors=True)     # one month on disk at a time
        result["months"].append(r)
        log.info("comext %s %s", p, json.dumps({k: r.get(k) for k in ("status", "rows", "extracted_bytes", "seconds")}))
    done = [m for m in result["months"] if m["status"] == "done"]
    result["added"] = {"months": len(done), "rows": sum(m["rows"] for m in done),
                       "archive_bytes": sum(m["archive_bytes"] for m in done),
                       "extracted_bytes": sum(m["extracted_bytes"] for m in done),
                       "parquet_bytes": sum(m["parquet_bytes"] for m in done)}
    result["status"] = "success"
    return result


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    from evsg.untrade.run import default_database
    p = argparse.ArgumentParser()
    p.add_argument("--bucket", default=os.environ.get("LAKE_BUCKET"))
    p.add_argument("--database", default=default_database())
    p.add_argument("--months", type=int, default=12)
    p.add_argument("--periods", nargs="*", help="explicit YYYYMM months instead of the latest --months")
    p.add_argument("--force", action="store_true", help="redo months that are already done")
    a = p.parse_args()
    if not a.bucket:
        sys.exit("LAKE_BUCKET is not set")
    if not 1 <= a.months <= 36:
        sys.exit("--months must be between 1 and 36")
    import boto3
    s3 = boto3.client("s3")
    try:
        result = run(a.bucket, a.database, a.months, a.periods, s3=s3, force=a.force)
    except Exception as exc:  # noqa: BLE001
        result = {"status": "error", "error": f"{type(exc).__name__}: {exc}"}
        print(json.dumps(result, indent=2))
        s3.put_object(Bucket=a.bucket, Key=f"{MARKERS}/last_run.json", Body=json.dumps(result, indent=2).encode())
        sys.exit(2)
    s3.put_object(Bucket=a.bucket, Key=f"{MARKERS}/last_run.json", Body=json.dumps(result, indent=2, default=str).encode())
    print(json.dumps(result, indent=2, default=str))


if __name__ == "__main__":
    main()
