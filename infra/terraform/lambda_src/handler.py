"""Placeholder Lambda: writes a small heartbeat file to the bronze layer.

It proves that the schedule, the IAM role and the bucket are wired correctly.
It does NOT download any data. Replace the body with your real ingest code
(for example the UN Comtrade pull) and keep the function name lambda_handler.
"""
import json
import os
from datetime import datetime, timezone

import boto3

s3 = boto3.client("s3")


def lambda_handler(event, context):
    run_at = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    key = f"bronze/_heartbeat/run_{run_at}.json"
    body = {"run_at_utc": run_at, "note": "placeholder, replace with real ingest code"}
    s3.put_object(
        Bucket=os.environ["LAKE_BUCKET"],
        Key=key,
        Body=json.dumps(body).encode("utf-8"),
    )
    return {"status": "ok", "key": key}
