# Architecture

## End-to-end flow

```text
Public APIs (Open-Meteo, GDELT, UN Comtrade)      VAHAN/TradeStat workbooks     Synthetic OEM tables
        |                         |                      | (initial load, manual)       | (initial load)
EventBridge Scheduler        GDELT poller on EC2         v                              v
 (06:30 IST daily;           (every 15 min)         scripts/initial_load.sh  ->  evsg.sources.files
  Comtrade monthly)               |                                  \               /
        v                         v                                   v             v
Lambda evsg-ingest           Kafka topic news.events (1 broker)     S3 bronze/public_files, bronze/synthetic_oem
 (stdlib + boto3)                 |
        |                    news-consumer (commit offsets AFTER the S3 write)
        v                         v
S3 bronze/<source>/ingest_date=YYYY-MM-DD/run_id=<id>/...   + metadata/manifests/<source>/.../run_id=<id>.json
        |
        | Lambda -> SSM Run Command "ev-supply-gap-run-pipeline" (skipped if the host is stopped;
        |           the host also runs the pipeline once at every boot)
        v
EC2 host (Docker): evsg.aws_pipeline
  1 pull     Bronze objects of COMPLETE runs only (those with a success manifest) -> lake/landing
  2 job 01   Bronze -> Silver (explicit schemas, quarantine, de-duplication, location standardisation)
  3 validate V00-V12 (public) + O01-O08 (OEM). Any ERROR: stop, publish quarantine + quality report only
  4 jobs 02-08  Gold feature tables and gold_product_supply_risk
  5 publish  S3 silver/, gold/ (Parquet, one file per table), quarantine/, metadata/quality-reports/, run manifest
  6 catalog  Glue crawler on gold/ only when the Gold schema changed or a table is missing from the catalog
        v
Glue Data Catalog (ev_supply_gap_gold) -> Athena workgroup (encrypted results, 100 MB scan limit)
Gold (local copy on the host / synced to a laptop) -> MCP server (read-only tools) -> LLM client + number guard
                                                   -> Streamlit dashboard
```

## Component responsibilities

| Component | Responsibility | Not its job |
|---|---|---|
| EventBridge Scheduler | Daily ingest (Open-Meteo + GDELT), monthly Comtrade, nightly EC2 stop; time zone Asia/Kolkata; passes `<aws.scheduler.scheduled-time>` so retries share one run id | Running anything heavy |
| Lambda `evsg-ingest` | Call APIs with timeout, retries, Retry-After, per-host rate limits and a deadline; validate the response shape; write raw payloads with `If-None-Match: *` and a manifest; isolate per-source failures; trigger the pipeline through SSM | Spark, ML, reshaping data |
| Kafka (1 broker, KRaft) | Carry genuinely event-like news: GDELT poller → `news.events` (3 partitions, 7-day retention) → consumer | Streaming static spreadsheets |
| news-consumer | Batch by size/time, write one JSONL object per partition named by offset range, **then** commit; poison messages go to `quarantine/news_stream/` | Classification (done in Spark job 06) |
| S3 | Bronze (immutable raw), Silver, Gold, quarantine, metadata (manifests, quality reports, run manifests, schema fingerprint), Athena results, deployments | Compute |
| PySpark (local mode) | Jobs 01-08 on one host | Being a distributed cluster: one EC2 host is single-node Spark |
| Glue crawler | Catalog `gold/` (table level 3: one table per folder); runs only after a successful publish with a schema change. With `catalog_mode = "direct"` there is no crawler: the pipeline registers the same tables from the Parquet schema | ETL |
| Athena | SQL on Gold (`athena_sql/` saved queries) | Serving the dashboard |
| MCP server | 14 read-only tools over Gold; each answer has data, provenance, data quality, formula id, caveats | Calculating in the LLM, writing data, ordering |
| Dashboard | Decision scenario, product risk, disruptions/ports/weather, market, imports, data quality and freshness | Hiding labels |
| Number guard | Rejects LLM text whose numbers are not in tool outputs | |

## Decisions and reasons

1. **Region `ap-south-1`.** Users and data are Indian; every service used (EC2, Lambda, Scheduler, S3, Glue, Athena,
   SSM, Budgets) has a Mumbai endpoint, and t3a.large is listed at about US$0.049/hour there. Region is a variable.
2. **Excel files are not fetched by Lambda.** VAHAN and TradeStat have no stable, documented download API. They are
   loaded once (content-addressed, idempotent) with `scripts/initial_load.sh`. Lambda fetches only real APIs.
3. **Spark runs on local disk; S3 sync instead of S3A.** One host, small data: copying the needed Bronze objects in
   and the results out avoids Hadoop-AWS jar version pinning and is easy to test (moto). `evsg.storage` is the adapter.
4. **Only complete runs are read.** A run without a success manifest (failed or in progress) is invisible to the
   pipeline, so a half-written ingest can never reach Silver.
5. **Validation sits between Silver and Gold for both data families.** Any ERROR blocks every Gold table; quarantine
   rows and the report are still published so the failure is visible in S3.
6. **Supply gap (SG-1) and risk score (RS-2) are separate.** SG-1 is evaluated in Spark; RS-2, drivers and actions use
   the same Python functions as the MCP tools (one implementation of each rule; a test asserts Spark = Python).
7. **Crawl on schema change only.** Gold tables are unpartitioned and replaced in place; Athena reads current files
   without a re-crawl. Each crawl bills at least 10 minutes, so this keeps the daily cost near zero.
8. **MCP is not exposed.** Default: stdio on the user's laptop against a synced read-only Gold copy. Optional:
   streamable HTTP inside the host, published on 127.0.0.1 only, bearer token from Parameter Store, FastMCP DNS-rebinding
   protection, reached by SSM port forwarding. No tool writes, orders or e-mails.
9. **The LLM never calculates.** Tools return numbers; the playbook renders a template report; an optional LLM may
   only rephrase it, and the number guard rejects any unsupported figure.
10. **Cost guardrails over enterprise controls.** No NAT gateway, VPC endpoints, MSK, EMR, load balancer or customer
    KMS keys. The 22 checkov exceptions this implies are listed with reasons in the Terraform.

## Security model

* IAM roles only (EC2 instance profile, Lambda, Glue, Scheduler). No IAM users, no access keys anywhere.
* Least privilege by S3 prefix: Lambda can write only `bronze/{open_meteo,gdelt_doc,comtrade}/` and manifests; the
  host cannot write raw Bronze except `bronze/news_stream/`; Glue reads only `gold/`.
* SSM documents with `allowedPattern` on every parameter; Lambda may run only the pipeline document on the one instance.
* S3: Block Public Access, ACLs disabled, versioning, SSE-S3, deny non-TLS and TLS < 1.2.
* EC2: IMDSv2 required (hop limit 2 for containers), encrypted gp3, no inbound rules, standard CPU credits.
* Secrets: only the optional Comtrade key and the MCP token, both as SSM SecureString created by the operator (never in
  Terraform state, code, images or `.env`).

## Streaming semantics

At-least-once. The producer is idempotent (`enable.idempotence`), envelopes carry a content-hash `event_id`; the
consumer de-duplicates within a process, names objects by offset range (a replay rewrites the same key and the sink
keeps the first copy), and Silver de-duplicates by `event_id` across files. One broker with replication factor 1:
if the broker volume is lost before the consumer stores a batch, those events are lost. Production would need 3+
brokers (or Amazon MSK) and replication factor 3.
