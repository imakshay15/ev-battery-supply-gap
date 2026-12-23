"""Infrastructure policy tests (text-level, no AWS needed) and smoke-test helpers against moto."""
import json
import re
from pathlib import Path

import pytest
import yaml

from conftest import ROOT

TF = ROOT / "infra" / "terraform"


def tf_text() -> str:
    return "\n".join(p.read_text() for p in sorted(TF.glob("*.tf")))


def test_region_defaults_to_mumbai_and_is_configurable():
    v = (TF / "variables.tf").read_text()
    assert re.search(r'variable "aws_region" \{[^}]*default\s*=\s*"ap-south-1"', v, re.S)


def test_bucket_is_never_force_destroyed_by_default():
    assert re.search(r'variable "force_destroy_bucket" \{.*?default\s*=\s*false', (TF / "variables.tf").read_text(), re.S)


def test_bronze_is_never_expired_by_lifecycle():
    s3 = (TF / "s3.tf").read_text()
    assert '"bronze/"' not in s3.split("aws_s3_bucket_lifecycle_configuration")[1].split("data \"aws_iam_policy_document\"")[0]


def test_imds_v2_with_hop_limit_for_containers_and_standard_credits():
    t = tf_text()
    assert 'http_tokens                 = "required"' in t and "http_put_response_hop_limit = 2" in t
    assert re.search(r'variable "cpu_credits".*?default\s*=\s*"standard"', (TF / "variables.tf").read_text(), re.S)


def test_lambda_runs_the_real_ingest_on_a_supported_runtime():
    t = tf_text()
    assert 'handler          = "evsg.sources.lambda_handler.lambda_handler"' in t
    assert re.search(r'variable "lambda_runtime".*?default\s*=\s*"python3\.1[3-9]"', (TF / "variables.tf").read_text(), re.S)
    assert "heartbeat" not in t.lower()


def test_lambda_can_only_write_its_own_bronze_prefixes():
    lam = (TF / "lambda.tf").read_text()
    put = re.search(r'sid\s*=\s*"WriteBronzeApiSources".*?resources = \[(.*?)\]', lam, re.S).group(1)
    assert "bronze/*" not in put and "silver" not in put and "gold" not in put
    assert "bronze/open_meteo/*" in put and "metadata/manifests/*" in put


def test_ec2_role_cannot_write_raw_bronze_except_the_stream():
    ec2 = (TF / "ec2.tf").read_text()
    put = re.search(r'sid\s*=\s*"WriteDerivedLayersAndStream".*?resources = \[(.*?)\]', ec2, re.S).group(1)
    assert "bronze/news_stream/*" in put and "bronze/*" not in put


def test_ssm_documents_validate_parameters():
    ssm = (TF / "ssm.tf").read_text()
    assert ssm.count('allowedPattern = "^[A-Za-z0-9._-]{1,64}$"') == 2


def test_allowed_cidrs_must_be_single_addresses():
    assert "/32$" in (TF / "variables.tf").read_text()


def test_athena_workgroup_is_encrypted_enforced_and_limited():
    t = tf_text()
    assert 'encryption_option = "SSE_S3"' in t and "enforce_workgroup_configuration    = true" in t
    assert "bytes_scanned_cutoff_per_query     = var.athena_bytes_scanned_cutoff" in t


def test_crawler_targets_only_gold_and_excludes_csv_copies():
    g = (TF / "glue_athena.tf").read_text()
    assert re.search(r'path\s*=\s*"s3://\$\{aws_s3_bucket.lake.bucket\}/gold/"', g) and '"_csv/**"' in g
    assert "TableLevelConfiguration = 3" in g


def test_every_checkov_skip_has_a_reason():
    for line in tf_text().splitlines():
        if "checkov:skip" in line:
            assert re.search(r"checkov:skip=CKV2?_AWS_\d+:.{20,}", line), line


def test_compose_publishes_ports_on_localhost_only():
    c = yaml.safe_load((ROOT / "docker" / "docker-compose.yml").read_text())
    for name, svc in c["services"].items():
        for port in svc.get("ports", []):
            assert port.startswith("127.0.0.1:") or port.startswith("${DASHBOARD_BIND:-127.0.0.1}:"), (name, port)
    long_running = {n for n, s in c["services"].items() if s.get("restart") == "unless-stopped"}
    assert {"kafka", "news-consumer", "news-poller", "dashboard", "mcp"} <= long_running


def test_no_secret_values_in_compose_or_user_data():
    text = (ROOT / "docker" / "docker-compose.aws.yml").read_text() + (TF / "templates" / "user_data.sh.tftpl").read_text()
    assert not re.search(r"AKIA[0-9A-Z]{16}|SECRET_ACCESS_KEY|PASSWORD", text, re.I)
    assert "EVSG_MCP_TOKEN_PARAM" in text          # only the parameter NAME travels, never the token


def test_host_scripts_are_uploaded_and_pass_shellcheck():
    import shutil
    import subprocess
    scripts = sorted((ROOT / "scripts").rglob("*.sh"))
    assert {"evsg-deploy.sh", "evsg-run-pipeline.sh", "evsg-host-setup.sh", "evsg-stack.sh", "evsg-smoke.sh"} <= {p.name for p in scripts}
    for p in scripts:
        assert subprocess.run(["bash", "-n", str(p)]).returncode == 0, p
    if shutil.which("shellcheck"):
        r = subprocess.run(["shellcheck", "-S", "warning", *map(str, scripts)], capture_output=True, text=True)
        assert r.returncode == 0, r.stdout


def test_athena_sql_files_reference_existing_gold_tables(pipeline_run):
    tables = {p.name for p in pipeline_run["gold"].iterdir() if p.is_dir() and not p.name.startswith("_")}
    for f in sorted((ROOT / "athena_sql").glob("*.sql")):
        used = set(re.findall(r"\b(gold_[a-z_]+)\b", f.read_text()))
        assert used and used <= tables, (f.name, used - tables)


# ----------------------------------------------------------------- smoke helpers on moto
@pytest.fixture
def aws(monkeypatch):
    moto = pytest.importorskip("moto")
    import boto3
    for k, v in {"AWS_DEFAULT_REGION": "ap-south-1", "AWS_ACCESS_KEY_ID": "testing", "AWS_SECRET_ACCESS_KEY": "testing"}.items():
        monkeypatch.setenv(k, v)
    with moto.mock_aws():
        yield boto3


def test_smoke_bucket_checks_detect_a_misconfigured_bucket(aws):
    from evsg.ops.smoke import Report, check_bucket
    s3 = aws.client("s3", region_name="ap-south-1")
    s3.create_bucket(Bucket="good", CreateBucketConfiguration={"LocationConstraint": "ap-south-1"})
    s3.put_bucket_versioning(Bucket="good", VersioningConfiguration={"Status": "Enabled"})
    s3.put_public_access_block(Bucket="good", PublicAccessBlockConfiguration={k: True for k in (
        "BlockPublicAcls", "IgnorePublicAcls", "BlockPublicPolicy", "RestrictPublicBuckets")})
    s3.put_bucket_encryption(Bucket="good", ServerSideEncryptionConfiguration={"Rules": [
        {"ApplyServerSideEncryptionByDefault": {"SSEAlgorithm": "AES256"}}]})
    s3.put_bucket_policy(Bucket="good", Policy=json.dumps({"Version": "2012-10-17", "Statement": [{
        "Sid": "DenyInsecureTransport", "Effect": "Deny", "Principal": "*", "Action": "s3:*",
        "Resource": ["arn:aws:s3:::good", "arn:aws:s3:::good/*"], "Condition": {"Bool": {"aws:SecureTransport": "false"}}}]}))
    rep = Report()
    check_bucket(s3, "good", rep)
    assert not rep.failed, rep.rows
    s3.put_public_access_block(Bucket="good", PublicAccessBlockConfiguration={
        "BlockPublicAcls": True, "IgnorePublicAcls": True, "BlockPublicPolicy": False, "RestrictPublicBuckets": True})
    rep2 = Report()
    check_bucket(s3, "good", rep2)
    assert rep2.failed


def test_smoke_catalog_and_workgroup_checks(aws):
    from evsg.ops.smoke import EXPECTED_TABLES, Report, check_catalog, check_workgroup
    glue = aws.client("glue", region_name="ap-south-1")
    glue.create_database(DatabaseInput={"Name": "db"})
    glue.create_crawler(Name="c", Role="arn:aws:iam::123456789012:role/r", DatabaseName="db", Targets={"S3Targets": [{"Path": "s3://b/gold/"}]})
    cols = [{"Name": n, "Type": "string"} for n in ("product_id", "supply_gap_units", "risk_score", "data_quality")]
    for t in EXPECTED_TABLES:
        glue.create_table(DatabaseName="db", TableInput={"Name": t, "StorageDescriptor": {"Columns": cols}})
    rep = Report()
    check_catalog(glue, "db", "c", rep, wait_s=5, sleep=lambda s: None)
    assert not rep.failed, rep.rows
    glue.create_table(DatabaseName="db", TableInput={"Name": "_csv", "StorageDescriptor": {"Columns": cols}})
    rep2 = Report()
    check_catalog(glue, "db", "c", rep2, wait_s=5, sleep=lambda s: None)
    assert ("glue no stray tables", "FAIL") in [(n, s) for n, s, _ in rep2.rows]
    rep_direct = Report()                                   # direct catalog mode: no crawler to wait for
    glue.delete_table(DatabaseName="db", Name="_csv")
    check_catalog(glue, "db", "", rep_direct, wait_s=5, sleep=lambda s: None)
    assert not rep_direct.failed and rep_direct.rows[0][0] == "glue catalog mode", rep_direct.rows
    athena = aws.client("athena", region_name="ap-south-1")
    athena.create_work_group(Name="wg", Configuration={"ResultConfiguration": {"OutputLocation": "s3://b/athena-results/",
                             "EncryptionConfiguration": {"EncryptionOption": "SSE_S3"}}, "EnforceWorkGroupConfiguration": True,
                             "BytesScannedCutoffPerQuery": 104857600})
    rep3 = Report()
    check_workgroup(athena, "wg", rep3)
    assert not rep3.failed, rep3.rows


def test_pipeline_container_gets_the_catalog_settings():
    """Both catalog modes need their setting inside the pipeline container (crawler name or database)."""
    import yaml
    aws = yaml.safe_load((ROOT / "docker" / "docker-compose.aws.yml").read_text())
    env = aws["services"]["pipeline"]["environment"]
    assert {"GLUE_CRAWLER", "GLUE_DATABASE", "LAKE_BUCKET"} <= set(env)
