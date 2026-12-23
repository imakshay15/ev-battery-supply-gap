"""One UN_TRADE run on the EC2 host (started by the <name>-untrade-run SSM document):

  python -m evsg.untrade.run --run-id <id> [--skip-stream]

  1. pull      bronze/untrade/ files listed in bronze/untrade/_manifest.json (size + SHA-256 checked), plus any
               processed CSVs the Comtrade Lambda wrote under bronze/untrade/comtrade_api/
  2. stream    procurement CSV -> Kafka topic untrade.procurement.events -> s3 bronze/untrade/procurement_stream/run_id=<id>/
               (--skip-stream reuses the newest stream run already in S3)
  3. spark     Bronze -> Silver Parquet (evsg.untrade.spark_job)
  4. publish   silver/untrade/<table>/ (sync: new files, then stale files removed; the bucket is versioned)
  5. catalog   one Glue table per Silver table in the database <project>_untrade, with the data origin
               (public or SYNTHETIC) in the table description and parameters
  6. report    metadata/untrade/runs/run_id=<id>.json and metadata/untrade/latest.json
Exit code 0 on success, 2 on any error (the report then has status=error).
"""
from __future__ import annotations

import argparse
import hashlib
import json
import logging
import os
import shutil
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

from evsg import config
from evsg.aws_pipeline import hive_type, table_input
from evsg.storage import _list, _sync_table

log = logging.getLogger("evsg.untrade")
BRONZE = "bronze/untrade"
NOT_PROCESSED = ("procurement_history/", "comtrade_json/")  # kept in S3 as raw archives only


def default_database() -> str:
    if os.environ.get("UNTRADE_GLUE_DATABASE"):
        return os.environ["UNTRADE_GLUE_DATABASE"]
    gold = os.environ.get("GLUE_DATABASE", "")
    return gold[: -len("_gold")] + "_untrade" if gold.endswith("_gold") else "ev_supply_gap_untrade"


def _sha256(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        for b in iter(lambda: fh.read(1 << 20), b""):
            h.update(b)
    return h.hexdigest()


def pull_landing(s3, bucket: str, landing: Path) -> dict:
    landing = Path(landing)
    try:
        manifest = json.loads(s3.get_object(Bucket=bucket, Key=f"{BRONZE}/_manifest.json")["Body"].read())
    except Exception as exc:  # noqa: BLE001
        raise RuntimeError(f"s3://{bucket}/{BRONZE}/_manifest.json not readable ({type(exc).__name__}): upload the data first "
                           "(scripts/mac_deploy.sh untrade-upload)") from exc
    got = {"downloaded": 0, "cached": 0, "files": 0}
    for f in manifest["files"]:
        if f["key"].startswith(NOT_PROCESSED):
            continue
        target = landing / f["key"]
        got["files"] += 1
        if target.exists() and target.stat().st_size == f["bytes"] and _sha256(target) == f["sha256"]:
            got["cached"] += 1
            continue
        target.parent.mkdir(parents=True, exist_ok=True)
        tmp = target.with_name(target.name + ".part")
        s3.download_file(bucket, f"{BRONZE}/{f['key']}", str(tmp))
        if tmp.stat().st_size != f["bytes"] or _sha256(tmp) != f["sha256"]:
            raise RuntimeError(f"{BRONZE}/{f['key']}: size or SHA-256 differs from the manifest")
        tmp.replace(target)
        got["downloaded"] += 1
    api = 0
    for obj in _list(s3, bucket, f"{BRONZE}/comtrade_api/processed/"):
        if obj["Key"].endswith(".csv"):
            target = landing / obj["Key"].removeprefix(f"{BRONZE}/")
            if not (target.exists() and target.stat().st_size == obj["Size"]):
                target.parent.mkdir(parents=True, exist_ok=True)
                s3.download_file(bucket, obj["Key"], str(target))
            api += 1
    got["comtrade_api_csv"] = api
    got["manifest_prepared_at_utc"] = manifest.get("prepared_at_utc")
    return got


def latest_stream_run(s3, bucket: str) -> str | None:
    runs, token = [], None
    while True:
        kw = {"Bucket": bucket, "Prefix": f"{BRONZE}/procurement_stream/", "Delimiter": "/"}
        if token:
            kw["ContinuationToken"] = token
        r = s3.list_objects_v2(**kw)
        runs += [p["Prefix"].rstrip("/").rsplit("run_id=", 1)[-1] for p in r.get("CommonPrefixes", [])]
        if not r.get("IsTruncated"):
            break
        token = r["NextContinuationToken"]
    if not runs:
        return None
    # newest by the last object time under each run
    def last_modified(run):
        return max((o["LastModified"] for o in _list(s3, bucket, f"{BRONZE}/procurement_stream/run_id={run}/")), default=None)
    return max(runs, key=lambda r: (last_modified(r) is not None, last_modified(r)))


def pull_stream(s3, bucket: str, run_id: str, root: Path) -> int:
    n = 0
    for obj in _list(s3, bucket, f"{BRONZE}/procurement_stream/run_id={run_id}/"):
        target = Path(root) / obj["Key"]
        if not target.exists():
            target.parent.mkdir(parents=True, exist_ok=True)
            s3.download_file(bucket, obj["Key"], str(target))
        n += 1
    return n


class TeeSink:
    """Write each stream object to S3 (the record) and to the local disk (Spark input), S3 first."""

    def __init__(self, s3_sink, local_sink):
        self.s3, self.local = s3_sink, local_sink

    def put_if_absent(self, key, body, content_type="application/json", metadata=None):
        outcome = self.s3.put_if_absent(key, body, content_type, metadata)
        self.local.put_if_absent(key, body, content_type, metadata)
        return outcome


def register(glue, database: str, bucket: str, silver_dir: Path, report: dict) -> dict:
    import pyarrow.parquet as pq
    done = {"created": [], "updated": []}
    for name, info in sorted(report.items()):
        files = sorted((Path(silver_dir) / name).glob("*.parquet"))
        if not files:
            continue
        cols = [{"Name": f.name.lower(), "Type": hive_type(f.type)} for f in pq.read_schema(files[0])]
        origin = info.get("origin", "")
        ti = table_input(name, bucket, cols, location=f"s3://{bucket}/silver/untrade/{name}/",
                         description=f"UN_TRADE Silver table. Data origin: {origin}"[:2048],
                         parameters={"evsg_registered_by": "evsg.untrade.run",
                                     "evsg_data_origin": "synthetic" if origin.startswith("SYNTHETIC") else "public"})
        try:
            glue.get_table(DatabaseName=database, Name=name)
            glue.update_table(DatabaseName=database, TableInput=ti)
            done["updated"].append(name)
        except glue.exceptions.EntityNotFoundException:
            glue.create_table(DatabaseName=database, TableInput=ti)
            done["created"].append(name)
    return done


def run(bucket: str, run_id: str, work: Path, database: str, broker: str, skip_stream: bool = False,
        s3=None, glue=None, spark=None) -> dict:
    import boto3
    from evsg.sources.sink import LocalSink, S3Sink
    from evsg.untrade import spark_job
    from evsg.untrade.stream import stream_csv
    s3 = s3 or boto3.client("s3")
    t0 = time.monotonic()
    work = Path(work)
    landing, stream_root, silver_dir = work / "landing", work / "stream", work / "silver"
    result: dict = {"run_id": run_id, "started_at_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
                    "database": database}
    result["pull"] = pull_landing(s3, bucket, landing)
    if stream_root.exists():
        shutil.rmtree(stream_root)          # only the current run's stream is kept on disk
    if skip_stream:
        stream_run = latest_stream_run(s3, bucket)
        if stream_run is None:
            raise RuntimeError("--skip-stream: no stream run in S3 yet; run once without --skip-stream")
        result["stream"] = {"reused_run_id": stream_run, "objects": pull_stream(s3, bucket, stream_run, stream_root)}
    else:
        stream_run = run_id
        sink = TeeSink(S3Sink(bucket, s3), LocalSink(stream_root))
        result["stream"] = stream_csv(broker, sink, landing / "procurement" / "procurement_source.csv.gz", run_id)
    stream_dir = stream_root / f"{BRONZE}/procurement_stream/run_id={stream_run}"
    if spark is None:
        from evsg.spark import get_spark
        spark = get_spark("untrade", shuffle_partitions=8)
    tables = spark_job.build_tables(spark, landing, stream_dir, bucket, stream_run)
    report = spark_job.write_tables(tables, silver_dir)
    result["checks"] = spark_job.checks({k: spark.read.parquet(str(silver_dir / k)) for k in report})
    result["tables"] = report
    published = []
    for name in sorted(report):
        published += _sync_table(s3, bucket, silver_dir / name, f"silver/untrade/{name}")
    result["publish"] = {"files": len(published), "bytes": sum(f["bytes"] for f in published)}
    glue = glue or boto3.client("glue")
    result["catalog"] = register(glue, database, bucket, silver_dir, report)
    result["status"] = "success"
    result["seconds"] = round(time.monotonic() - t0, 1)
    return result


def write_report(s3, bucket: str, result: dict) -> None:
    body = json.dumps(result, indent=2, default=str).encode()
    s3.put_object(Bucket=bucket, Key=f"metadata/untrade/runs/run_id={result['run_id']}.json", Body=body)
    if result.get("status") == "success":
        s3.put_object(Bucket=bucket, Key="metadata/untrade/latest.json", Body=body)


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    p = argparse.ArgumentParser()
    p.add_argument("--bucket", default=os.environ.get("LAKE_BUCKET"))
    p.add_argument("--run-id", default="untrade-" + datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ"))
    p.add_argument("--database", default=default_database())
    p.add_argument("--broker", default=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"))
    p.add_argument("--skip-stream", action="store_true", help="reuse the newest procurement stream run in S3")
    p.add_argument("--work", default=str(config.LAKE_DIR / "untrade"))
    a = p.parse_args()
    if not a.bucket:
        sys.exit("LAKE_BUCKET is not set")
    import boto3
    s3 = boto3.client("s3")
    try:
        result = run(a.bucket, a.run_id, Path(a.work), a.database, a.broker, a.skip_stream, s3=s3)
    except Exception as exc:  # noqa: BLE001
        result = {"run_id": a.run_id, "status": "error", "error": f"{type(exc).__name__}: {exc}"}
        try:
            write_report(s3, a.bucket, result)
        except Exception:  # noqa: BLE001
            pass
        print(json.dumps(result, indent=2))
        sys.exit(2)
    write_report(s3, a.bucket, result)
    print(json.dumps(result, indent=2, default=str))


if __name__ == "__main__":
    main()
