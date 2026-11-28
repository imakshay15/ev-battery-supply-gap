"""The scheduled pipeline run on the EC2 host:  S3 Bronze -> Spark -> S3 Silver/Gold -> Glue crawler.

  python -m evsg.aws_pipeline --bucket $LAKE_BUCKET --run-id <id> [--crawler ev-supply-gap-gold-crawler]

Steps
  1. pull     Bronze objects of complete runs into lake/landing (evsg.storage.pull)
  2. build    pipeline.run('all') with the newest public-file and synthetic loads
  3. publish  on success: Silver + Gold + quarantine + quality report; on a blocked build only
              quarantine and the quality report (Gold in S3 is left as it was)
  4. catalog  start the Glue crawler on gold/ (only after a successful publish)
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


def run(bucket: str, run_id: str, lake: Path, output: Path, crawler: str | None, s3=None, glue=None) -> dict:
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
    if status == "success" and crawler:
        if glue is None:
            import boto3
            glue = boto3.client("glue")
        result["crawler"] = start_crawler(glue, crawler)
    return result


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    p = argparse.ArgumentParser()
    p.add_argument("--bucket", default=os.environ.get("LAKE_BUCKET"))
    p.add_argument("--run-id", default="manual-" + datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ"))
    p.add_argument("--crawler", default=os.environ.get("GLUE_CRAWLER"))
    args = p.parse_args()
    if not args.bucket:
        sys.exit("LAKE_BUCKET is not set")
    try:
        result = run(args.bucket, args.run_id, config.LAKE_DIR, config.OUTPUT_DIR, args.crawler)
    except Exception as exc:  # noqa: BLE001
        print(json.dumps({"run_id": args.run_id, "status": "error", "error": f"{type(exc).__name__}: {exc}"}))
        sys.exit(2)
    print(json.dumps(result, indent=2, default=str))
    sys.exit(0 if result["status"] == "success" else 1 if result["status"] == "blocked_by_validation" else 2)


if __name__ == "__main__":
    main()
