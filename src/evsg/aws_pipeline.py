"""The scheduled pipeline run on the EC2 host:  S3 Bronze -> Spark -> S3 Silver/Gold -> Glue Data Catalog.

  python -m evsg.aws_pipeline --bucket $LAKE_BUCKET --run-id <id> [--crawler ev-supply-gap-gold-crawler | --database ev_supply_gap_gold]

Steps
  1. pull     Bronze objects of complete runs into lake/landing (evsg.storage.pull)
  2. build    pipeline.run('all') with the newest public-file and synthetic loads
  3. publish  on success: Silver + Gold + quarantine + quality report; on a blocked build only
              quarantine and the quality report (Gold in S3 is left as it was)
  4. catalog  after a successful publish, and only when the Gold schema changed or the catalog lacks a
              table (Athena reads replaced files without a re-crawl), either
                - crawler mode: start the Glue crawler on gold/, or
                - direct mode (no crawler, e.g. accounts where Glue crawlers are not enabled): create or
                  update one Glue table per Gold folder from the Parquet schema (CreateTable/UpdateTable)
Exit code 0 on success, 1 when validation blocked Gold, 2 on an infrastructure error.
"""
from __future__ import annotations

import argparse
import json
import logging
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

from evsg import config
from evsg.storage import publish, pull

log = logging.getLogger("evsg.aws_pipeline")


def start_crawler(glue, name: str) -> str:
    state = glue.get_crawler(Name=name)["Crawler"]["State"]
    if state != "READY":
        return f"not started: crawler is {state}"
    glue.start_crawler(Name=name)
    return "started"


def gold_schema(gold_dir: Path) -> dict:
    """{table: [[column, type], ...]} from the Parquet footers of the local Gold build."""
    import pyarrow.parquet as pq
    out = {}
    for t in sorted(p for p in Path(gold_dir).iterdir() if p.is_dir() and not p.name.startswith("_")):
        files = sorted(t.glob("*.parquet"))
        if files:
            out[t.name] = [[f.name, str(f.type)] for f in pq.read_schema(files[0])]
    return out


def hive_type(t) -> str:
    """Glue/Athena (Hive DDL) type for a pyarrow type."""
    import pyarrow as pa
    T = pa.types
    if T.is_boolean(t): return "boolean"
    if T.is_int8(t): return "tinyint"
    if T.is_int16(t) or T.is_uint8(t): return "smallint"
    if T.is_int32(t) or T.is_uint16(t): return "int"
    if T.is_int64(t) or T.is_uint32(t): return "bigint"
    if T.is_uint64(t): return "decimal(20,0)"
    if T.is_float16(t) or T.is_float32(t): return "float"
    if T.is_float64(t): return "double"
    if T.is_decimal(t): return f"decimal({t.precision},{t.scale})"
    if T.is_date(t): return "date"
    if T.is_timestamp(t): return "timestamp"
    if T.is_binary(t) or T.is_large_binary(t): return "binary"
    if T.is_list(t) or T.is_large_list(t): return f"array<{hive_type(t.value_type)}>"
    if T.is_map(t): return f"map<{hive_type(t.key_type)},{hive_type(t.item_type)}>"
    if T.is_struct(t): return "struct<" + ",".join(f"{f.name.lower()}:{hive_type(f.type)}" for f in t) + ">"
    return "string"  # string, large_string, null, dictionary-encoded strings


def table_input(name: str, bucket: str, columns: list[dict], location: str | None = None,
                description: str | None = None, parameters: dict | None = None) -> dict:
    return {
        "Name": name,
        "Description": description or "EV supply-gap Gold table (registered by evsg.aws_pipeline from the Parquet schema)",
        "TableType": "EXTERNAL_TABLE",
        "Parameters": {"classification": "parquet", "EXTERNAL": "TRUE", "evsg_registered_by": "aws_pipeline",
                       **(parameters or {})},
        "StorageDescriptor": {
            "Columns": columns,
            "Location": location or f"s3://{bucket}/gold/{name}/",
            "InputFormat": "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat",
            "OutputFormat": "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat",
            "SerdeInfo": {"SerializationLibrary": "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe",
                          "Parameters": {"serialization.format": "1"}},
        },
    }


def register_tables(glue, database: str, bucket: str, gold_dir: Path) -> dict:
    """Create or update one Glue table per local Gold folder (direct mode; replaces the crawler).
    Tables are unpartitioned and their files are replaced in place, so the schema is all Athena needs."""
    import pyarrow.parquet as pq
    done = {"created": [], "updated": []}
    for t in sorted(p for p in Path(gold_dir).iterdir() if p.is_dir() and not p.name.startswith("_")):
        files = sorted(t.glob("*.parquet"))
        if not files:
            continue
        cols = [{"Name": f.name.lower(), "Type": hive_type(f.type)} for f in pq.read_schema(files[0])]
        ti = table_input(t.name, bucket, cols)
        try:
            glue.get_table(DatabaseName=database, Name=t.name)
            glue.update_table(DatabaseName=database, TableInput=ti)
            done["updated"].append(t.name)
        except glue.exceptions.EntityNotFoundException:
            glue.create_table(DatabaseName=database, TableInput=ti)
            done["created"].append(t.name)
    return done


def catalog_needs_refresh(s3, glue, bucket: str, crawler: str | None, gold_dir: Path, force: bool = False,
                          database: str | None = None) -> tuple[bool, str, dict]:
    """The Gold tables are not partitioned and are replaced in place, so Athena sees new rows without a
    re-crawl. A crawl (about 10 billed minutes) is only needed when a table or column changes, or when the
    catalog is missing a table. This keeps the daily cost near zero."""
    schema = gold_schema(gold_dir)
    if force:
        return True, "forced", schema
    try:
        old = json.loads(s3.get_object(Bucket=bucket, Key="metadata/gold/_schema.json")["Body"].read())
    except Exception:  # noqa: BLE001 - first run
        old = None
    if old != schema:
        return True, "schema changed" if old else "first publish", schema
    try:
        db = database or glue.get_crawler(Name=crawler)["Crawler"]["DatabaseName"]
        have = {t["Name"] for t in glue.get_tables(DatabaseName=db)["TableList"]}
        missing = sorted(set(schema) - have)
        if missing:
            return True, f"catalog missing {missing[:3]}", schema
    except Exception as exc:  # noqa: BLE001
        return True, f"catalog not readable ({type(exc).__name__})", schema
    return False, "schema unchanged and catalog complete", schema


def run(bucket: str, run_id: str, lake: Path, output: Path, crawler: str | None, s3=None, glue=None,
        force_crawl: bool = False, database: str | None = None) -> dict:
    from evsg import pipeline
    if s3 is None:
        import boto3
        s3 = boto3.client("s3")
    landing = lake / "landing"
    got = pull(s3, bucket, landing)
    if "public_files_dir" not in got:
        return {"run_id": run_id, "status": "error", "reason": "no complete public_files load in S3. Run: python -m evsg.sources.files public ...", "pull": got}
    syn = got.get("synthetic_oem_dir") or str(config.SYNTHETIC_DIR)
    code = pipeline.run("all", raw_dir=Path(got["public_files_dir"]), lake_dir=lake, output_dir=output,
                        synthetic_dir=Path(syn), landing_dir=landing)
    status = "success" if code == 0 else "blocked_by_validation"
    pub = publish(s3, bucket, lake, output, run_id, status)
    result = {"run_id": run_id, "status": status, "pull": got, "publish": pub, "synthetic_source": syn}
    if status == "success" and (crawler or database):
        if glue is None:
            import boto3
            glue = boto3.client("glue")
        need, why, schema = catalog_needs_refresh(s3, glue, bucket, crawler, lake / "gold", force_crawl, database)
        result["catalog_reason"] = why
        if crawler:
            result["catalog_mode"] = "crawler"
            result["crawler"] = start_crawler(glue, crawler) if need else "skipped"
            ok = result["crawler"] == "started" or not need
        else:
            result["catalog_mode"] = "direct"
            result["catalog"] = register_tables(glue, database, bucket, lake / "gold") if need else "skipped"
            ok = True
        result["crawler_reason"] = why  # kept for existing log readers
        if ok:
            s3.put_object(Bucket=bucket, Key="metadata/gold/_schema.json", Body=json.dumps(schema, indent=1).encode())
    return result


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    p = argparse.ArgumentParser()
    p.add_argument("--bucket", default=os.environ.get("LAKE_BUCKET"))
    p.add_argument("--run-id", default="manual-" + datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ"))
    p.add_argument("--crawler", default=os.environ.get("GLUE_CRAWLER") or None,
                   help="Glue crawler to start (crawler mode). Empty = direct mode, needs --database")
    p.add_argument("--database", default=os.environ.get("GLUE_DATABASE") or None,
                   help="Glue database for direct mode (tables registered from the Parquet schema)")
    p.add_argument("--force-crawl", action="store_true", help="start the Glue crawler even if the Gold schema is unchanged")
    args = p.parse_args()
    if not args.bucket:
        sys.exit("LAKE_BUCKET is not set")
    try:
        result = run(args.bucket, args.run_id, config.LAKE_DIR, config.OUTPUT_DIR, args.crawler,
                     force_crawl=args.force_crawl, database=args.database)
    except Exception as exc:  # noqa: BLE001
        print(json.dumps({"run_id": args.run_id, "status": "error", "error": f"{type(exc).__name__}: {exc}"}))
        sys.exit(2)
    print(json.dumps(result, indent=2, default=str))
    sys.exit(0 if result["status"] == "success" else 1 if result["status"] == "blocked_by_validation" else 2)


if __name__ == "__main__":
    main()
