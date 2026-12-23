"""End-to-end smoke test of the deployed stack. Run from a laptop signed in with the AWS CLI:

  scripts/smoke_test.sh                 (reads Terraform outputs)
  python -m evsg.ops.smoke --bucket .. --instance-id .. --region ap-south-1 ...

Order (each step names what it proves):
  identity   who is calling (account and ARN only; no credentials are printed)
  s3         bucket is private, versioned, encrypted, TLS-only
  lambda     a manual ingest writes a Bronze payload + manifest (live Open-Meteo call)
  host       SSM agent online; containers, Kafka round trip, Spark, dashboard, MCP auth (scripts/ec2/evsg-smoke.sh)
  pipeline   SSM pipeline run publishes Gold and a success run manifest
  glue       crawler finished; expected tables and columns exist
  athena     workgroup is encrypted and scan-limited; a SELECT on a Gold table succeeds
  budget     the monthly budget exists (an alert, not a cap)
Nothing here deletes data or creates billable resources beyond one Lambda run, one pipeline run,
one crawler run and two tiny Athena queries (cents).
"""
from __future__ import annotations

import argparse
import json
import subprocess
import sys
import time
from dataclasses import dataclass, field

EXPECTED_TABLES = {"gold_product_supply_risk", "gold_import_concentration_year", "gold_registrations_year",
                   "gold_inventory_coverage", "gold_supplier_performance", "gold_port_features"}


@dataclass
class Report:
    rows: list[tuple[str, str, str]] = field(default_factory=list)

    def add(self, name: str, ok: bool | None, detail: str = "") -> bool:
        self.rows.append((name, "PASS" if ok else "SKIP" if ok is None else "FAIL", detail))
        return bool(ok)

    @property
    def failed(self) -> bool:
        return any(s == "FAIL" for _, s, _ in self.rows)

    def print(self) -> None:
        for name, status, detail in self.rows:
            print(f"{status:4s}  {name:28s} {detail}")


def check_bucket(s3, bucket: str, rep: Report) -> None:
    v = s3.get_bucket_versioning(Bucket=bucket).get("Status")
    rep.add("s3 versioning", v == "Enabled", str(v))
    pab = s3.get_public_access_block(Bucket=bucket)["PublicAccessBlockConfiguration"]
    rep.add("s3 public access blocked", all(pab.values()), json.dumps(pab))
    enc = s3.get_bucket_encryption(Bucket=bucket)["ServerSideEncryptionConfiguration"]["Rules"][0]
    rep.add("s3 default encryption", enc["ApplyServerSideEncryptionByDefault"]["SSEAlgorithm"] in ("AES256", "aws:kms"),
            enc["ApplyServerSideEncryptionByDefault"]["SSEAlgorithm"])
    pol = s3.get_bucket_policy(Bucket=bucket)["Policy"]
    rep.add("s3 TLS-only policy", "aws:SecureTransport" in pol, "DenyInsecureTransport present" if "aws:SecureTransport" in pol else "missing")


def check_catalog(glue, database: str, crawler: str, rep: Report, wait_s: int = 900, sleep=time.sleep) -> None:
    if crawler:
        end = time.time() + wait_s
        state = None
        while time.time() < end:
            c = glue.get_crawler(Name=crawler)["Crawler"]
            state = c["State"]
            if state == "READY":
                break
            sleep(15)
        last = c.get("LastCrawl", {}) if state else {}
        rep.add("glue crawler finished", state == "READY" and last.get("Status", "SUCCEEDED") == "SUCCEEDED",
                f"state={state} last={last.get('Status')} {last.get('ErrorMessage', '')}")
    else:
        rep.add("glue catalog mode", True, "direct: tables registered by the pipeline (no crawler)")
    tables = {t["Name"]: t for t in glue.get_tables(DatabaseName=database)["TableList"]}
    missing = EXPECTED_TABLES - set(tables)
    rep.add("glue expected tables", not missing, f"{len(tables)} tables; missing={sorted(missing)}")
    if "gold_product_supply_risk" in tables:
        cols = {c["Name"] for c in tables["gold_product_supply_risk"]["StorageDescriptor"]["Columns"]}
        need = {"product_id", "supply_gap_units", "risk_score", "data_quality"}
        rep.add("glue columns of product table", need <= cols, f"missing={sorted(need - cols)}")
    odd = [n for n in tables if n.startswith(("_", "csv")) or "csv" in n]
    rep.add("glue no stray tables", not odd, str(odd))


def check_workgroup(athena, workgroup: str, rep: Report) -> dict:
    wg = athena.get_work_group(WorkGroup=workgroup)["WorkGroup"]["Configuration"]
    enc = wg.get("ResultConfiguration", {}).get("EncryptionConfiguration", {}).get("EncryptionOption")
    rep.add("athena results encrypted", enc in ("SSE_S3", "SSE_KMS", "CSE_KMS"), str(enc))
    rep.add("athena scan limit", bool(wg.get("BytesScannedCutoffPerQuery")), f"{wg.get('BytesScannedCutoffPerQuery')} bytes")
    rep.add("athena config enforced", wg.get("EnforceWorkGroupConfiguration") is True, "")
    return wg


def run_query(athena, workgroup: str, database: str, sql: str, sleep=time.sleep) -> dict:
    qid = athena.start_query_execution(QueryString=sql, WorkGroup=workgroup,
                                       QueryExecutionContext={"Database": database})["QueryExecutionId"]
    for _ in range(120):
        q = athena.get_query_execution(QueryExecutionId=qid)["QueryExecution"]
        if q["Status"]["State"] in ("SUCCEEDED", "FAILED", "CANCELLED"):
            break
        sleep(2)
    out = {"state": q["Status"]["State"], "reason": q["Status"].get("StateChangeReason", ""),
           "bytes": q.get("Statistics", {}).get("DataScannedInBytes")}
    if out["state"] == "SUCCEEDED":
        rows = athena.get_query_results(QueryExecutionId=qid)["ResultSet"]["Rows"]
        out["rows"] = [[c.get("VarCharValue") for c in r["Data"]] for r in rows]
    return out


def ssm_run(ssm, instance: str, document: str, params: dict, log_group: str | None, timeout_s: int = 3000,
            sleep=time.sleep) -> dict:
    kw = {"InstanceIds": [instance], "DocumentName": document, "Parameters": params, "TimeoutSeconds": 600}
    if log_group:
        kw["CloudWatchOutputConfig"] = {"CloudWatchLogGroupName": log_group, "CloudWatchOutputEnabled": True}
    cid = ssm.send_command(**kw)["Command"]["CommandId"]
    end = time.time() + timeout_s
    inv = {"Status": "Pending"}
    while time.time() < end:
        sleep(5)
        try:
            inv = ssm.get_command_invocation(CommandId=cid, InstanceId=instance)
        except Exception:  # noqa: BLE001 - invocation not registered yet
            continue
        if inv["Status"] in ("Success", "Failed", "Cancelled", "TimedOut"):
            break
    return {"status": inv["Status"], "out": inv.get("StandardOutputContent", ""), "err": inv.get("StandardErrorContent", ""),
            "command_id": cid}


def tf_outputs(tf_dir: str) -> dict:
    raw = subprocess.run(["terraform", f"-chdir={tf_dir}", "output", "-json"], check=True, capture_output=True, text=True).stdout
    return {k: v["value"] for k, v in json.loads(raw).items()}


def main() -> None:
    import boto3
    p = argparse.ArgumentParser()
    p.add_argument("--tf-dir")
    p.add_argument("--skip", nargs="*", default=[], choices=["lambda", "host", "pipeline", "glue", "athena", "budget"])
    a = p.parse_args()
    o = tf_outputs(a.tf_dir) if a.tf_dir else {}
    region, bucket, instance = o["region"], o["lake_bucket"], o["ec2_instance_id"]
    session = boto3.Session(region_name=region)
    rep = Report()

    ident = session.client("sts").get_caller_identity()
    rep.add("identity", True, f"account {ident['Account']} as {ident['Arn'].split(':')[-1]}")
    s3 = session.client("s3")
    check_bucket(s3, bucket, rep)

    if "lambda" not in a.skip:
        run_id = "smoke-" + time.strftime("%Y%m%dT%H%M%S")
        r = session.client("lambda").invoke(FunctionName=o["lambda_name"], InvocationType="RequestResponse",
                                            Payload=json.dumps({"sources": ["open_meteo"], "run_id": run_id}).encode())
        body = json.loads(r["Payload"].read() or b"{}")
        ok = r.get("FunctionError") is None and body.get("sources", {}).get("open_meteo", {}).get("status") == "complete"
        rep.add("lambda ingest (live Open-Meteo)", ok, json.dumps(body)[:200])
        key = f"metadata/manifests/open_meteo/ingest_date={body.get('ingest_date')}/run_id={run_id}.json"
        try:
            s3.head_object(Bucket=bucket, Key=key)
            rep.add("bronze manifest written", True, key)
        except Exception as exc:  # noqa: BLE001
            rep.add("bronze manifest written", False, f"{key}: {exc}")

    ssm = session.client("ssm")
    info = ssm.describe_instance_information(Filters=[{"Key": "InstanceIds", "Values": [instance]}])["InstanceInformationList"]
    online = bool(info) and info[0]["PingStatus"] == "Online"
    rep.add("host SSM agent online", online, "start the host: aws ec2 start-instances ..." if not online else info[0]["PlatformName"])
    if online and "host" not in a.skip:
        r = ssm_run(ssm, instance, "AWS-RunShellScript", {"commands": ["/opt/evsg/bin/evsg-smoke.sh"]}, o.get("ssm_log_group"), 900)
        for line in r["out"].splitlines():
            if line[:4] in ("PASS", "FAIL", "SKIP"):
                rep.add("host " + line[5:].split(":")[0], {"PASS": True, "FAIL": False}.get(line[:4]), line[5:][:150])
        rep.add("host smoke command", r["status"] == "Success", r["status"])
    if online and "pipeline" not in a.skip:
        run_id = "smoke-pipeline-" + time.strftime("%Y%m%dT%H%M%S")
        r = ssm_run(ssm, instance, o["run_pipeline_document"], {"runId": [run_id]}, o.get("ssm_log_group"))
        rep.add("pipeline run via SSM", r["status"] == "Success", r["status"] + " " + r["out"][-200:].replace("\n", " "))
        try:
            m = json.loads(s3.get_object(Bucket=bucket, Key=f"metadata/pipeline-runs/run_id={run_id}.json")["Body"].read())
            rep.add("pipeline run manifest", m["status"] == "success", f"{m['status']}, {m['files']} files")
        except Exception as exc:  # noqa: BLE001
            rep.add("pipeline run manifest", False, str(exc)[:150])
    if "glue" not in a.skip:
        check_catalog(session.client("glue"), o["glue_database"], o.get("glue_crawler_name") or "", rep)
    if "athena" not in a.skip:
        athena = session.client("athena")
        check_workgroup(athena, o["athena_workgroup"], rep)
        q = run_query(athena, o["athena_workgroup"], o["glue_database"],
                      "SELECT product_id, gap_status, risk_band FROM gold_product_supply_risk ORDER BY product_id")
        rep.add("athena query on gold", q["state"] == "SUCCEEDED" and len(q.get("rows", [])) > 1,
                f"{q['state']} rows={len(q.get('rows', [])) - 1} scanned={q.get('bytes')} bytes {q['reason']}")
    if "budget" not in a.skip:
        try:
            b = session.client("budgets").describe_budgets(AccountId=ident["Account"])["Budgets"]
            rep.add("budget exists (alert only)", any(x["BudgetName"].endswith("-monthly") for x in b), f"{len(b)} budgets")
        except Exception as exc:  # noqa: BLE001
            rep.add("budget exists (alert only)", None, f"not readable with this role: {exc}"[:150])
    rep.print()
    sys.exit(1 if rep.failed else 0)


if __name__ == "__main__":
    main()
