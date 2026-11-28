"""AWS Lambda entry point: scheduled batch ingestion into S3 Bronze.

Invoked by EventBridge Scheduler with an input such as
  {"sources": ["open_meteo", "gdelt_doc"], "scheduled_time": "<aws.scheduler.scheduled-time>"}
The scheduled time is the same on every retry of one scheduled run, so it makes a stable run id
(sched-20261128T013000Z). A manual test invoke can pass {"run_id": "manual-test-1"}.

After ingestion, if PIPELINE_TRIGGER=ssm and something new was written, the function asks
SSM Run Command to run the pipeline document on the EC2 host. If the host is stopped, the
request is logged as skipped (the host runs the pipeline at boot instead). Spark never runs here.

Environment:
  LAKE_BUCKET            bucket name (required)
  DEFAULT_SOURCES        comma list used when the event names none (default "open_meteo,gdelt_doc")
  COMTRADE_KEY_PARAM     SSM SecureString name holding an optional UN Comtrade key
  PIPELINE_TRIGGER       "ssm" or "none"
  PIPELINE_INSTANCE_ID   EC2 instance id
  PIPELINE_DOCUMENT      SSM document name that runs the pipeline
  SSM_LOG_GROUP          CloudWatch log group for the command output
"""
from __future__ import annotations

import json
import logging
import os
import re
import uuid
from datetime import datetime, timezone

from evsg.sources.base import HttpClient
from evsg.sources.comtrade import ComtradeAdapter
from evsg.sources.gdelt import GdeltDocAdapter
from evsg.sources.ingest import ingest_sources
from evsg.sources.open_meteo import OpenMeteoAdapter
from evsg.sources.sink import S3Sink

logging.getLogger().setLevel(logging.INFO)
log = logging.getLogger("evsg.lambda")

SAFETY_MARGIN_S = 15.0
KNOWN = ("open_meteo", "gdelt_doc", "comtrade")


class IngestFailed(RuntimeError):
    """Raised after all sources ran if any failed, so CloudWatch counts an error and the async
    invocation is retried. The retry skips sources that already completed."""


def run_identity(event: dict, now: datetime) -> tuple[str, str]:
    if event.get("run_id"):
        run_id = re.sub(r"[^A-Za-z0-9._-]", "-", str(event["run_id"]))[:64]
        return now.date().isoformat(), run_id
    st = event.get("scheduled_time")
    if st and not str(st).startswith("<"):
        ts = datetime.fromisoformat(str(st).replace("Z", "+00:00")).astimezone(timezone.utc)
        return ts.date().isoformat(), "sched-" + ts.strftime("%Y%m%dT%H%M%SZ")
    return now.date().isoformat(), "adhoc-" + now.strftime("%Y%m%dT%H%M%SZ") + "-" + uuid.uuid4().hex[:6]


def _comtrade_key(ssm, name: str | None) -> str | None:
    if not name:
        return None
    try:
        return ssm.get_parameter(Name=name, WithDecryption=True)["Parameter"]["Value"]
    except Exception as exc:  # noqa: BLE001 - parameter is optional
        if "ParameterNotFound" in type(exc).__name__ or "ParameterNotFound" in str(exc):
            return None
        raise


def build_adapters(names: list[str], comtrade_key: str | None):
    out = []
    for n in names:
        if n == "open_meteo":
            out.append(OpenMeteoAdapter())
        elif n == "gdelt_doc":
            out.append(GdeltDocAdapter())
        elif n == "comtrade":
            out.append(ComtradeAdapter(api_key=comtrade_key))
        else:
            raise ValueError(f"unknown source '{n}'. Known: {', '.join(KNOWN)}")
    return out


def trigger_pipeline(ssm, run_id: str) -> dict:
    instance = os.environ.get("PIPELINE_INSTANCE_ID")
    document = os.environ.get("PIPELINE_DOCUMENT")
    if os.environ.get("PIPELINE_TRIGGER", "none") != "ssm" or not instance or not document:
        return {"status": "disabled"}
    kwargs = {"InstanceIds": [instance], "DocumentName": document, "Parameters": {"runId": [run_id]},
              "Comment": f"evsg pipeline after ingest {run_id}"[:100], "TimeoutSeconds": 600}
    if os.environ.get("SSM_LOG_GROUP"):
        kwargs["CloudWatchOutputConfig"] = {"CloudWatchLogGroupName": os.environ["SSM_LOG_GROUP"],
                                            "CloudWatchOutputEnabled": True}
    try:
        cmd = ssm.send_command(**kwargs)["Command"]
        return {"status": "sent", "command_id": cmd["CommandId"]}
    except Exception as exc:  # noqa: BLE001
        text = f"{type(exc).__name__}: {exc}"
        if "InvalidInstanceId" in text:
            # The instance is stopped or not registered with SSM. Not an ingestion failure:
            # the host runs the pipeline when it next boots (evsg-pipeline-on-boot.service).
            return {"status": "skipped_instance_not_running", "detail": text[:300]}
        return {"status": "trigger_failed", "detail": text[:300]}


def lambda_handler(event, context, *, s3_client=None, ssm_client=None, opener=None, now=None):
    event = event or {}
    now = now or datetime.now(timezone.utc)
    ingest_date, run_id = run_identity(event, now)
    names = event.get("sources") or [s.strip() for s in os.environ.get("DEFAULT_SOURCES", "open_meteo,gdelt_doc").split(",") if s.strip()]

    if ssm_client is None and (os.environ.get("COMTRADE_KEY_PARAM") or os.environ.get("PIPELINE_TRIGGER") == "ssm"):
        import boto3
        ssm_client = boto3.client("ssm")
    key = _comtrade_key(ssm_client, os.environ.get("COMTRADE_KEY_PARAM")) if "comtrade" in names and ssm_client else None
    adapters = build_adapters(names, key)

    remaining = context.get_remaining_time_in_millis() / 1000.0 if context is not None else 600.0
    client = HttpClient(timeout_s=20, retries=2, deadline_s=max(5.0, remaining - SAFETY_MARGIN_S), opener=opener)
    sink = S3Sink(os.environ.get("LAKE_BUCKET", ""), client=s3_client)
    summary = ingest_sources(adapters, sink, client, ingest_date, run_id, now=lambda: now)

    new_objects = sum(v.get("new_objects", 0) for v in summary.values())
    trigger = trigger_pipeline(ssm_client, run_id) if (new_objects and ssm_client) else {"status": "not_needed"}
    result = {"run_id": run_id, "ingest_date": ingest_date, "bucket": sink.describe(), "sources": summary,
              "http_calls": client.calls, "pipeline_trigger": trigger}
    log.info(json.dumps({"event": "ingest_run", **result}, default=str))
    failed = [k for k, v in summary.items() if v["status"] == "failed"]
    if failed:
        raise IngestFailed(f"sources failed: {failed}. Details: " + json.dumps({k: summary[k] for k in failed})[:800])
    return result


# Kept for the Terraform default handler name ("handler.lambda_handler" in older configs).
handler = lambda_handler
