"""End-to-end on simulated AWS (moto): Bronze in S3 -> Spark -> Silver/Gold in S3 -> Glue crawler started.

This exercises the same code the EC2 host runs. S3 and Glue are moto simulations; Spark is real.
"""
import json
import shutil
from pathlib import Path

import pytest

from conftest import ROOT
from evsg.sources.files import load_files
from evsg.sources.sink import S3Sink

FIX = Path(__file__).parent / "fixtures"


@pytest.fixture
def aws(monkeypatch):
    moto = pytest.importorskip("moto")
    import boto3
    for k, v in {"AWS_DEFAULT_REGION": "ap-south-1", "AWS_ACCESS_KEY_ID": "testing", "AWS_SECRET_ACCESS_KEY": "testing"}.items():
        monkeypatch.setenv(k, v)
    with moto.mock_aws():
        s3 = boto3.client("s3", region_name="ap-south-1")
        s3.create_bucket(Bucket="lake", CreateBucketConfiguration={"LocationConstraint": "ap-south-1"})
        glue = boto3.client("glue", region_name="ap-south-1")
        glue.create_database(DatabaseInput={"Name": "evsg_gold"})
        glue.create_crawler(Name="gold-crawler", Role="arn:aws:iam::123456789012:role/glue", DatabaseName="evsg_gold",
                            Targets={"S3Targets": [{"Path": "s3://lake/gold/"}]})
        yield s3, glue


def _keys(s3, prefix):
    return [o["Key"] for o in s3.list_objects_v2(Bucket="lake", Prefix=prefix).get("Contents", [])]


def test_s3_bronze_to_gold_and_crawler(aws, tmp_path):
    from evsg import aws_pipeline
    s3, glue = aws
    sink = S3Sink("lake", client=s3)
    assert load_files(sink, "public", ROOT / "data" / "raw", "2026-11-27")["status"] == "loaded"
    assert load_files(sink, "synthetic", ROOT / "data" / "synthetic", "2026-11-27")["status"] == "loaded"
    # one live payload, written the way the Lambda writes it (payload + success manifest)
    from evsg.sources import gdelt
    from evsg.sources.base import HttpClient
    from evsg.sources.ingest import ingest_sources
    import io

    class R(io.BytesIO):
        headers = {}
        def __enter__(self): return self
        def __exit__(self, *a): return False
    client = HttpClient(opener=lambda req, timeout: R((FIX / "gdelt_artlist.json").read_bytes()))
    client.min_interval_s["api.gdeltproject.org"] = 0
    ingest_sources([gdelt.GdeltDocAdapter(queries={"india_logistics": "strike"})], sink, client, "2026-11-27", "sched-x")

    lake, out = tmp_path / "lake", tmp_path / "out"
    r = aws_pipeline.run("lake", "run-1", lake, out, "gold-crawler", s3=s3, glue=glue)
    assert r["status"] == "success", r
    assert r["crawler"] == "started" and r["crawler_reason"] == "first publish"
    assert glue.get_crawler(Name="gold-crawler")["Crawler"]["State"] == "RUNNING"
    gold = _keys(s3, "gold/")
    tables = {k.split("/")[1] for k in gold}
    assert {"gold_product_supply_risk", "gold_import_concentration_year", "gold_disruption_events"} <= tables
    assert not any("/_csv/" in k or k.endswith(("_SUCCESS", ".crc")) for k in gold)   # nothing for Glue to mis-crawl
    assert all(k.endswith(".parquet") for k in gold)
    assert _keys(s3, "silver/silver_product_master/") and _keys(s3, "quarantine/")
    rep = json.loads(s3.get_object(Bucket="lake", Key="metadata/quality-reports/latest/validation_report.json")["Body"].read())
    assert rep["summary"]["errors"] == 0
    run = json.loads(s3.get_object(Bucket="lake", Key="metadata/pipeline-runs/run_id=run-1.json")["Body"].read())
    assert run["status"] == "success" and run["files"] == len(run["objects"])
    # the GDELT payload reached the Gold disruption table through S3 -> landing -> Spark
    import pandas as pd
    ev = pd.read_parquet(lake / "gold" / "gold_disruption_events")
    assert set(ev["location"]) == {"Pune", "JNPT"}


def test_blocked_build_publishes_quality_report_but_not_gold(aws, tmp_path):
    from evsg import aws_pipeline
    s3, glue = aws
    sink = S3Sink("lake", client=s3)
    load_files(sink, "public", ROOT / "data" / "raw", "2026-11-27")
    bad = tmp_path / "syn"
    shutil.copytree(ROOT / "data" / "synthetic", bad)
    with open(bad / "demand_history.csv", "a") as fh:
        fh.write("2026-11-27,BMS001,Pune,-1,synthetic_demo\n")
    load_files(sink, "synthetic", bad, "2026-11-27")
    r = aws_pipeline.run("lake", "run-bad", tmp_path / "lake", tmp_path / "out", "gold-crawler", s3=s3, glue=glue)
    assert r["status"] == "blocked_by_validation" and "crawler" not in r
    assert _keys(s3, "gold/") == [] and _keys(s3, "silver/") == []
    assert _keys(s3, "quarantine/demand_history/") or _keys(s3, "quarantine/oem_demand_history/")
    rep = json.loads(s3.get_object(Bucket="lake", Key="metadata/quality-reports/run_id=run-bad/validation_report.json")["Body"].read())
    assert rep["summary"]["status"] == "FAIL"


def test_no_public_load_is_reported_clearly(aws, tmp_path):
    from evsg import aws_pipeline
    s3, glue = aws
    r = aws_pipeline.run("lake", "run-0", tmp_path / "lake", tmp_path / "out", None, s3=s3, glue=glue)
    assert r["status"] == "error" and "public_files" in r["reason"]


def test_crawler_runs_only_when_the_gold_schema_changes(aws, tmp_path):
    from evsg import aws_pipeline
    s3, glue = aws
    gold = tmp_path / "gold" / "gold_x"
    gold.mkdir(parents=True)
    import pandas as pd
    pd.DataFrame({"a": [1]}).to_parquet(gold / "part-0.parquet")
    need, why, schema = aws_pipeline.catalog_needs_refresh(s3, glue, "lake", "gold-crawler", tmp_path / "gold")
    assert need and why == "first publish"
    s3.put_object(Bucket="lake", Key="metadata/gold/_schema.json", Body=json.dumps(schema).encode())
    need, why, _ = aws_pipeline.catalog_needs_refresh(s3, glue, "lake", "gold-crawler", tmp_path / "gold")
    assert need and "catalog missing" in why                       # schema same, but the table is not in Glue yet
    glue.create_table(DatabaseName="evsg_gold", TableInput={"Name": "gold_x"})
    need, why, _ = aws_pipeline.catalog_needs_refresh(s3, glue, "lake", "gold-crawler", tmp_path / "gold")
    assert not need and why == "schema unchanged and catalog complete"
    pd.DataFrame({"a": [1], "b": ["new column"]}).to_parquet(gold / "part-0.parquet")
    assert aws_pipeline.catalog_needs_refresh(s3, glue, "lake", "gold-crawler", tmp_path / "gold")[1] == "schema changed"


def test_direct_catalog_mode_registers_gold_tables_without_a_crawler(aws, tmp_path):
    """Accounts that may not use Glue crawlers: the pipeline creates/updates the Glue tables itself."""
    from evsg import aws_pipeline
    s3, glue = aws
    import pandas as pd
    gold = tmp_path / "lake" / "gold"
    (gold / "gold_x").mkdir(parents=True)
    (gold / "_csv").mkdir()
    pd.DataFrame({"Product_ID": ["P1"], "units": [3], "score": [0.5], "d": pd.to_datetime(["2026-11-27"]).date,
                  "ok": [True]}).to_parquet(gold / "gold_x" / "part-0.parquet")
    done = aws_pipeline.register_tables(glue, "evsg_gold", "lake", gold)
    assert done == {"created": ["gold_x"], "updated": []}
    t = glue.get_table(DatabaseName="evsg_gold", Name="gold_x")["Table"]
    sd = t["StorageDescriptor"]
    assert sd["Location"] == "s3://lake/gold/gold_x/"
    assert [(c["Name"], c["Type"]) for c in sd["Columns"]] == [
        ("product_id", "string"), ("units", "bigint"), ("score", "double"), ("d", "date"), ("ok", "boolean")]
    assert sd["SerdeInfo"]["SerializationLibrary"].endswith("ParquetHiveSerDe") and t["TableType"] == "EXTERNAL_TABLE"
    pd.DataFrame({"a": [1]}).to_parquet(gold / "gold_x" / "part-0.parquet")
    assert aws_pipeline.register_tables(glue, "evsg_gold", "lake", gold)["updated"] == ["gold_x"]
    assert [c["Name"] for c in glue.get_table(DatabaseName="evsg_gold", Name="gold_x")["Table"]["StorageDescriptor"]["Columns"]] == ["a"]
    # needs-refresh works without a crawler when the database is given
    need, why, _ = aws_pipeline.catalog_needs_refresh(s3, glue, "lake", None, gold, database="evsg_gold")
    assert need and why == "first publish"


def test_hive_types_cover_nested_and_decimal():
    import pyarrow as pa
    from evsg.aws_pipeline import hive_type
    assert hive_type(pa.decimal128(10, 2)) == "decimal(10,2)"
    assert hive_type(pa.list_(pa.string())) == "array<string>"
    assert hive_type(pa.struct([("A", pa.int32())])) == "struct<a:int>"
    assert hive_type(pa.timestamp("us")) == "timestamp"
    assert hive_type(pa.int16()) == "smallint" and hive_type(pa.float32()) == "float"
