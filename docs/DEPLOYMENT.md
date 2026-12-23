# Deployment

Nothing in this guide was applied to a real AWS account from the build environment. Commands are exact; "Expected"
shows what a correct run prints. Steps marked **(billable)** create or run resources that cost money.

## 0. Prerequisites (laptop)
* AWS account; an IAM Identity Center (SSO) user or role that can create the resources (for a personal account, a
  permission set such as AdministratorAccess is the usual choice). **No IAM user access keys.**
* AWS CLI v2, the Session Manager plugin, Terraform ≥ 1.5 (tested 1.17.2), Python 3.12 with Java 17/21, git.
```bash
aws configure sso --profile evsg          # once
aws sso login --profile evsg
export AWS_PROFILE=evsg AWS_REGION=ap-south-1
aws sts get-caller-identity --query '{Account:Account,Arn:Arn}' --output table   # shows who you are; prints no secret
python3.12 -m venv .venv && source .venv/bin/activate && pip install -r requirements-dev.lock.txt
pytest -q && make tf-check                # local proof before spending money
```

## 1. Local run (no AWS)
```bash
python -m evsg.pipeline all               # Expected: "[validate] {... 'errors': 0, 'warnings': 2 ...}" then "[gold-product] {...}"
streamlit run src/evsg/dashboard/app.py   # http://localhost:8501
docker compose -f docker/docker-compose.yml build                          # optional: image
COMPOSE_PROFILES=streaming docker compose -f docker/docker-compose.yml up -d   # Kafka + poller + consumer (local folder)
docker compose -f docker/docker-compose.yml --profile jobs run --rm pipeline
```

## 2. Infrastructure with Terraform (billable after apply)
```bash
cd infra/terraform
cp terraform.tfvars.example terraform.tfvars      # set aws_profile and budget_email; keep aws_region = ap-south-1
terraform init                                    # downloads hashicorp/aws ~> 6.0, random, archive
terraform validate
terraform plan -out tfplan                        # Expected: "Plan: 60 to add, 0 to change, 0 to destroy."
```
Review the plan. It creates: S3 bucket (private, versioned, SSE-S3, TLS-only, lifecycle), 6 prefix markers and the
host scripts; EC2 t3a.large (encrypted gp3 30 GB, IMDSv2, no inbound rule) with its role; Lambda (python3.13, arm64)
with a dead-letter queue; 3 EventBridge schedules; 2 SSM documents; Glue database, crawler and security configuration;
Athena workgroup and 8 saved queries; 3 log groups; SNS topic + e-mail subscription; 2 alarms; a monthly budget.
**Apply only after you have read the plan and the cost section below:**
```bash
terraform apply tfplan                            # (billable)
terraform output                                  # bucket, instance id, tunnel commands, document names
```
Then confirm the "AWS Notification - Subscription Confirmation" e-mail (otherwise alarms are not delivered).

The EC2 user data installs Docker and the Compose plugin (checksum-verified), writes `/etc/evsg/evsg.env` (names
only, no secrets), installs `evsg-stack.service` and `evsg-pipeline-on-boot.service`, and waits for a release.

### If Glue says "Account ... is denied access"

Some new AWS accounts may not yet use Glue crawlers: `CreateSecurityConfiguration` / `CreateCrawler` fail with
`AccessDeniedException: Account <id> is denied access`, while the Glue Data Catalog itself (databases, tables) works.
Set `catalog_mode = "direct"` in `terraform.tfvars`, then plan and apply again. No crawler or security configuration
is created; the pipeline registers one Glue table per Gold folder from the Parquet schema (CreateTable/UpdateTable,
limited by IAM to the project's Gold database) and only when the schema changes. Athena queries are unchanged and the
crawler cost line drops to 0. Switch back to `"crawler"` later if you prefer (AWS Support can enable Glue for the account).

## 3. Optional secrets (Parameter Store SecureString; never in files or Terraform state)
```bash
# MCP HTTP transport token (needed only for the remote MCP endpoint)
aws ssm put-parameter --name /ev-supply-gap/mcp_token --type SecureString --value "$(openssl rand -hex 32)"
# UN Comtrade subscription key (optional; without it the keyless preview API is used)
aws ssm put-parameter --name /ev-supply-gap/comtrade_key --type SecureString --value '<your key>'
```

## 4. Load the static inputs (billable: S3 storage, cents)
```bash
scripts/initial_load.sh
```
Expected: two JSON blocks with `"status": "loaded"` (`public_files`: 22 files; `synthetic_oem`: 8 files). Running it
again prints `"already_loaded"`. Before deploying much later than 2026-11-27, re-anchor the synthetic data:
`python -m evsg.synthetic.generate --out data/synthetic --reference-date $(date +%F)`, commit, and load again.

## 5. Deploy the application to the host
```bash
scripts/deploy.sh
```
Expected (first deploy 5-10 minutes for the image build): `Status: Success` and `[deploy] release <sha>-<time> active`,
with `docker compose ps` listing `kafka`, `news-poller`, `news-consumer`, `dashboard` (and `mcp` if the token exists).
If the host is stopped, the release is uploaded and installed at the next boot.

## 6. First pipeline run, ingest and catalog (billable: cents)
```bash
scripts/run_pipeline.sh first-run
```
Expected in the output: `"status": "success"`, `"crawler": "started"`, `"crawler_reason": "first publish"`
(with `catalog_mode = "direct"`: `"catalog_mode": "direct"` and `"catalog": {"created": [...21 gold tables...]}`).
Trigger the scheduled ingest by hand (the schedule runs daily at 06:30 IST):
```bash
aws lambda invoke --function-name ev-supply-gap-ingest --cli-binary-format raw-in-base64-out \
  --payload '{"sources":["open_meteo","gdelt_doc"],"run_id":"manual-1"}' /dev/stdout
```
Expected: `"open_meteo": {"status": "complete", "objects": 5 ...}`, `"gdelt_doc": {"status": "complete", "objects": 3 ...}`
and `"pipeline_trigger": {"status": "sent", ...}` (or `skipped_instance_not_running` when the host is stopped).
A failing source raises `IngestFailed`, writes `...run_id=manual-1.error.json`, and the alarm e-mails you; re-invoking
with the same `run_id` repeats only the failed source.

## 7. Verify end to end
```bash
scripts/smoke_test.sh
```
Expected: PASS for identity, S3 (versioning, public access block, encryption, TLS policy), Lambda ingest, Bronze
manifest, SSM agent, host containers, dashboard health, MCP rejects a missing token, Kafka round trip, Spark, pipeline
run and manifest, Glue tables and columns, Athena encryption/scan limit/query, budget. Exit code 0.

## 8. Use it
Dashboard (no open port; SSM tunnel):
```bash
aws ssm start-session --target <instance-id> --document-name AWS-StartPortForwardingSession \
  --parameters portNumber=8501,localPortNumber=8501        # then open http://localhost:8501
```
MCP, recommended (stdio, read-only Gold copy on your laptop; needs only read access to gold/ and metadata/):
```bash
python -m evsg.mcp_server.sync_gold --bucket <lake_bucket> --to ~/evsg
```
```json
{ "mcpServers": { "ev-supply-gap": { "command": "/path/to/.venv/bin/python", "args": ["-m", "evsg.mcp_server.server"],
  "env": { "PYTHONPATH": "/path/to/ev-supply-gap/src", "EVSG_LAKE_DIR": "/home/you/evsg",
           "EVSG_OUTPUT_DIR": "/home/you/evsg/output", "EVSG_CONFIG_DIR": "/path/to/ev-supply-gap/config" } } } }
```
MCP over HTTP (remote host; token required; port 8765 published on 127.0.0.1 only):
```bash
aws ssm start-session --target <instance-id> --document-name AWS-StartPortForwardingSession --parameters portNumber=8765,localPortNumber=8765
# client endpoint http://localhost:8765/mcp with header  Authorization: Bearer $(aws ssm get-parameter --name /ev-supply-gap/mcp_token --with-decryption --query Parameter.Value --output text)
```
The LLM runs on your side (for example Ollama on the laptop with an MCP-capable client). A large local model is not
installed on the t3a.large host: it has 8 GiB RAM shared with Spark and Kafka.

Athena: open the `ev-supply-gap` workgroup, database `ev_supply_gap_gold`, "Saved queries" (from `athena_sql/`), or
```bash
aws athena start-query-execution --work-group ev-supply-gap --query-execution-context Database=ev_supply_gap_gold \
  --query-string "SELECT product_id, gap_status, risk_band FROM gold_product_supply_risk"
```

## 9. Stop paying (and what still bills)
```bash
aws ec2 stop-instances --instance-ids <instance-id>     # also done nightly at 23:00 IST by the auto-stop schedule
aws ec2 start-instances --instance-ids <instance-id>    # the host restarts the stack and runs the pipeline once
```
A stopped host does **not** bill instance hours or the public IPv4 address (released on stop). It still bills the
30 GB EBS volume, S3 storage and CloudWatch log storage. The daily Lambda keeps ingesting into Bronze (a fraction of
a cent per day) and the pipeline catches up at the next boot.

## 10. Delete everything (destructive; needs your explicit decision)
`force_destroy_bucket = false` makes `terraform destroy` fail while the bucket holds data. That is intentional.
```bash
aws s3 sync s3://<lake_bucket> ./backup-lake            # 1. back up (current versions)
# 2. only if you really want to delete the data: set force_destroy_bucket = true in terraform.tfvars, then
terraform -chdir=infra/terraform apply -target=aws_s3_bucket.lake
terraform -chdir=infra/terraform destroy                # removes all resources, including the bucket and its versions
```
Parameter Store values you created by hand are not managed by Terraform: delete them with `aws ssm delete-parameter`.

## Cost (estimate, ap-south-1, on-demand, excluding tax; verify in the AWS Pricing Calculator)

| Item | Unit price used | 24 x 7 | Auto-stop, ~8 h x 22 days | Host stopped all month |
|---|---|---|---|---|
| EC2 t3a.large (standard credits) | about US$0.0493/hour (third-party price listings for Mumbai) | ≈ 36.0 | ≈ 8.7 | 0 |
| Public IPv4 address (while running) | US$0.005/hour | 3.65 | 0.88 | 0 |
| EBS gp3 30 GB | estimate ≈ US$0.09/GB-month (gp2 in Mumbai is listed around US$0.114; gp3 is up to 20% cheaper) | ≈ 2.7 | ≈ 2.7 | ≈ 2.7 |
| Glue crawler | US$0.44/DPU-hour, 10-minute minimum per crawl; runs only on schema change | < 0.5 | < 0.5 | 0 |
| Lambda (30 runs x ~40 s x 256 MB, arm64), Scheduler, SQS, SNS, SSM | | < 0.1 | < 0.1 | < 0.1 |
| S3 (< 1 GB), Athena (US$5/TB, 10 MB minimum per query), CloudWatch logs | | < 1 | < 1 | < 0.5 |
| AWS Budgets (alerts only, no actions) | free | 0 | 0 | 0 |
| **Approximate total (US$/month)** | | **≈ 43** | **≈ 14** | **≈ 3** |

The default budget is US$25 with e-mails at 50% and 80% actual and 100% forecast. **A budget only alerts; it does not
stop or cap spending.** Running 24 x 7 exceeds it; the nightly auto-stop and stopping the host when idle are the
real controls. Free-tier eligibility is not assumed. Main cost drivers: EC2 hours, then EBS.

## Region choice
`ap-south-1` (Mumbai) is the default: the users, plants and data sources are Indian, and EventBridge Scheduler,
Lambda (python3.13 and arm64), Glue, Athena, EC2 t3a, SSM and Budgets are all available there. t3a.large is listed at
about US$0.049/hour in Mumbai, the cheapest region for that type in the listings consulted. Change `aws_region` to
move; nothing else is region-specific.

## Remote state (optional, for teams)
State is local and git-ignored. To share it, create a versioned, encrypted bucket for state once (by hand or a tiny
separate configuration), then add to `versions.tf` and run `terraform init -migrate-state`:
```hcl
backend "s3" { bucket = "<state-bucket>" key = "ev-supply-gap/terraform.tfstate" region = "ap-south-1"
               use_lockfile = true  encrypt = true }   # S3-native locking (Terraform 1.10+), no DynamoDB table needed
```
Do this deliberately after the first apply; it is not automated here.

## Dependency notes
* Spark Kafka source (`streaming/spark_stream.py`, kind `kafka`) needs
  `--packages org.apache.spark:spark-sql-kafka-0-10_2.13:<pyspark version>`. The deployed flow does not use it: the
  consumer writes to Bronze and Spark job 06 classifies in batch.
* `.terraform.lock.hcl` is git-ignored because the build environment installed providers from a local mirror (one
  platform). Run `terraform init` (it creates the lock file) and commit it from your own machine if you want pinning.
* Docker images: `python:3.12-slim-bookworm`, `apache/kafka:3.9.1`. Pin them by digest after the first successful pull.
