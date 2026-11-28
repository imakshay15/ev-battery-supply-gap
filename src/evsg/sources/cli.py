"""Run the same ingestion the Lambda runs, from a laptop or the EC2 host.

  python -m evsg.sources.cli --sources open_meteo gdelt_doc --local-dir lake/landing
  python -m evsg.sources.cli --sources open_meteo --bucket $LAKE_BUCKET --run-id manual-1
"""
from __future__ import annotations

import argparse
import json
import logging
from datetime import datetime, timezone
from pathlib import Path

from evsg.sources.base import HttpClient
from evsg.sources.ingest import ingest_sources
from evsg.sources.lambda_handler import KNOWN, build_adapters
from evsg.sources.sink import LocalSink, S3Sink


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    p = argparse.ArgumentParser()
    p.add_argument("--sources", nargs="+", default=["open_meteo", "gdelt_doc"], choices=KNOWN)
    p.add_argument("--bucket")
    p.add_argument("--local-dir", default="lake/landing")
    p.add_argument("--run-id")
    args = p.parse_args()
    now = datetime.now(timezone.utc)
    run_id = args.run_id or "cli-" + now.strftime("%Y%m%dT%H%M%SZ")
    sink = S3Sink(args.bucket) if args.bucket else LocalSink(Path(args.local_dir))
    summary = ingest_sources(build_adapters(args.sources, None), sink, HttpClient(), now.date().isoformat(), run_id)
    print(json.dumps({"run_id": run_id, "sink": sink.describe(), "sources": summary}, indent=2))


if __name__ == "__main__":
    main()
