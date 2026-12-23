"""Read-only views of the UN_TRADE data lake for the dashboard: run reports from S3 and small Athena queries.

Works only on the AWS host (needs LAKE_BUCKET and ATHENA_WORKGROUP and the instance role). Elsewhere
available() is False and the dashboard shows a note instead. Results are cached for six hours, so the
dashboard scans the lake at most a few times a day (each query scans at most a few hundred MB: under US$0.002).
"""
from __future__ import annotations

import json
import os
import time

import pandas as pd
import streamlit as st

PREFIXES = ("bronze/untrade/", "silver/untrade/")


def available() -> bool:
    return bool(os.environ.get("LAKE_BUCKET") and os.environ.get("ATHENA_WORKGROUP"))


def database() -> str:
    from evsg.untrade.run import default_database
    return default_database()


def _client(name: str):
    import boto3
    return boto3.client(name, region_name=os.environ.get("AWS_REGION", "ap-south-1"))


@st.cache_data(ttl=600, show_spinner=False)
def s3_json(key: str) -> dict | None:
    try:
        body = _client("s3").get_object(Bucket=os.environ["LAKE_BUCKET"], Key=key)["Body"].read()
        return json.loads(body)
    except Exception:  # noqa: BLE001
        return None


@st.cache_data(ttl=600, show_spinner=False)
def storage() -> dict:
    """Objects and bytes under the UN_TRADE prefixes."""
    s3, out = _client("s3"), {}
    for prefix in PREFIXES:
        n = size = 0
        for page in s3.get_paginator("list_objects_v2").paginate(Bucket=os.environ["LAKE_BUCKET"], Prefix=prefix):
            for o in page.get("Contents", []):
                n, size = n + 1, size + o["Size"]
        out[prefix] = {"objects": n, "bytes": size}
    return out


@st.cache_data(ttl=6 * 3600, show_spinner=False)
def query(sql: str) -> tuple[pd.DataFrame, float]:
    """Run one Athena query in the project workgroup. Returns (rows, MB scanned)."""
    athena = _client("athena")
    qid = athena.start_query_execution(QueryString=sql, WorkGroup=os.environ["ATHENA_WORKGROUP"])["QueryExecutionId"]
    for _ in range(120):
        ex = athena.get_query_execution(QueryExecutionId=qid)["QueryExecution"]
        state = ex["Status"]["State"]
        if state in ("SUCCEEDED", "FAILED", "CANCELLED"):
            break
        time.sleep(1)
    if state != "SUCCEEDED":
        raise RuntimeError(f"Athena query {state}: {ex['Status'].get('StateChangeReason', '')}")
    rows, cols, token = [], None, None
    while True:
        kw = {"QueryExecutionId": qid, "MaxResults": 1000, **({"NextToken": token} if token else {})}
        r = athena.get_query_results(**kw)
        data = [[c.get("VarCharValue") for c in row["Data"]] for row in r["ResultSet"]["Rows"]]
        if cols is None:
            cols, data = data[0], data[1:]
        rows += data
        token = r.get("NextToken")
        if not token:
            break
    df = pd.DataFrame(rows, columns=cols)
    for c in df.columns:
        conv = pd.to_numeric(df[c], errors="coerce")
        if conv.notna().sum() == df[c].notna().sum():
            df[c] = conv
    return df, ex.get("Statistics", {}).get("DataScannedInBytes", 0) / 1e6
