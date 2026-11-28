# Runbook

Names below assume `project_name = ev-supply-gap`; take exact values from `terraform output`.

## Daily operation (automatic)
| Time (IST) | What | Where to look |
|---|---|---|
| 06:30 | Scheduler invokes `ev-supply-gap-ingest` (Open-Meteo + GDELT) | Log group `/aws/lambda/ev-supply-gap-ingest`; `metadata/manifests/` |
| right after | Lambda sends `ev-supply-gap-run-pipeline` to the host (if running) | SSM Run Command history; log group `/ev-supply-gap/ssm-commands` |
| continuous | GDELT poller → Kafka → consumer → `bronze/news_stream/` (host running) | Log group `/ev-supply-gap/containers` |
| 5th of month 07:00 | Comtrade ingest | same as ingest |
| 23:00 | Host stopped by schedule | EC2 console |
| at boot | Stack starts; pipeline runs once (`evsg-pipeline-on-boot`) | `journalctl -u evsg-pipeline-on-boot` |

Health at a glance: `scripts/smoke_test.sh --skip pipeline` (no pipeline run, a few cents of Athena/Glue reads).

## Failed ingestion (alarm e-mail "ev-supply-gap-ingest-errors")
1. Find the failed source: `aws s3 ls s3://<bucket>/metadata/manifests/ --recursive | grep error.json | tail`.
2. Read it: `aws s3 cp s3://<bucket>/<key> -`. Typical causes: HTTP 429 (GDELT rate limit), API outage, changed
   response shape (`SourceError: ... lacks ...`), `DeadlineExceeded` (raise the Lambda timeout).
3. Re-run the same run id; completed sources are skipped, payloads are never overwritten:
   `aws lambda invoke --function-name ev-supply-gap-ingest --cli-binary-format raw-in-base64-out --payload '{"run_id":"<run_id>"}' /dev/stdout`
4. Events that failed twice are in the dead-letter queue `ev-supply-gap-ingest-dlq` (14 days).
5. A changed API shape is a code change: update the adapter and its fixture test, then `terraform apply` (repackages the Lambda).

## Failed or blocked pipeline run
* Output: SSM command output (log group `/ev-supply-gap/ssm-commands`) or on the host
  `sudo docker compose --project-name evsg ... logs pipeline`.
* Exit 1 = **validation blocked Gold**. Read `s3://<bucket>/metadata/quality-reports/latest/VALIDATION_REPORT.md` and
  `quarantine/<table>/`. Gold in S3 is unchanged (still the last good build). Fix the input (for example re-download a
  TradeStat file and re-run `scripts/initial_load.sh`, which creates a new content-addressed run), then rerun.
* Exit 2 = infrastructure error (S3 access, Spark out of memory, no public load). For memory: lower
  `EVSG_SPARK_DRIVER_MEMORY` or use a larger `instance_type`.
* Rerun: `scripts/run_pipeline.sh <new-run-id>`. Runs are idempotent and serialised by a lock.

## Reprocessing and backfill
* Bronze is immutable and never expires, so any day can be rebuilt. The pipeline always reads all complete runs
  (last 120 per live source) plus the newest static loads.
* Full rebuild on the host: `sudo rm -rf /opt/evsg/data/lake/silver /opt/evsg/data/lake/gold` then rerun.
* Reclassify old news with a new classifier: deploy the code; the next run re-derives `gold_disruption_events`.
* Roll back Gold: the bucket is versioned (30 days of old versions for silver/gold/quarantine).
  `aws s3api list-object-versions --bucket <b> --prefix gold/gold_product_supply_risk/` then copy the wanted version back.
* Roll back the application: `scripts/deploy.sh <older-version>` (names are under `deployments/releases/`).

## Glue and Athena troubleshooting
* Tables missing: `aws glue get-crawler --name ev-supply-gap-gold-crawler --query 'Crawler.{State:State,Last:LastCrawl}'`.
  Force a crawl: on the host `docker compose ... run --rm pipeline python -m evsg.aws_pipeline --force-crawl`, or
  `aws glue start-crawler --name ev-supply-gap-gold-crawler`.
* `HIVE_BAD_DATA` / column type errors after a code change: the schema fingerprint changes and triggers a crawl on
  the next run; force one if needed.
* "Query exhausted resources" or "bytes scanned limit": the workgroup limit (100 MB) is deliberate. Filter columns, or
  raise `athena_bytes_scanned_cutoff`.
* Stray tables (for example from `_csv`): delete them in Glue; the crawler excludes `_csv/**` and underscore files.

## Kafka
* Consumer lag: `sudo docker exec evsg-kafka-1 /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group evsg-news-to-s3`.
* Consumer crash loop: check `quarantine/news_stream/` for poison messages and the container log. Offsets are committed
  only after a batch is stored, so a restart re-reads uncommitted messages; duplicates are removed in Silver.
* Lost broker volume (single broker): events not yet stored in S3 are lost. Bronze keeps everything already stored, and
  the daily GDELT Lambda ingest is an independent second path for news.

## Security operations
* Rotate the MCP token: `aws ssm put-parameter --name /ev-supply-gap/mcp_token --type SecureString --overwrite --value "$(openssl rand -hex 32)"`,
  then `sudo systemctl restart evsg-stack` on the host.
* Shell access only through `aws ssm start-session` (logged in CloudTrail). Never open port 22.
* If `allowed_cidrs` was set temporarily, remove it and `terraform apply` again.

## Cost controls
* Budget e-mails at 50/80% actual and 100% forecast; they do not stop anything.
* Stop the host when idle (`aws ec2 stop-instances ...`); the nightly schedule stops it anyway.
* Check spend: Cost Explorer filtered by tag `Project = ev-supply-gap` (activate the cost-allocation tag once in the
  Billing console).
* The crawler runs only on schema change; Athena results expire after 30 days; logs are kept 14 days.
