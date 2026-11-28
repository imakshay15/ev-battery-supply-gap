# Implementation status

Status as of 2026-11-28. **Verified** means executed in the build environment, with the evidence named.
**Not verified** means written and checked statically but never executed against the real service.
Build environment: Python 3.12, Java 21, PySpark 4.3.0, Terraform 1.17.2 + hashicorp/aws 6.73.0, Docker 29 (no
registry access), no AWS account, no outbound access to the public data APIs.

## Target diagram → implementation

| Diagram box | Implementation | Status | Evidence |
|---|---|---|---|
| EventBridge, daily schedule | `scheduler.tf`: daily ingest 06:30 IST, monthly Comtrade, nightly EC2 stop | Not verified (planned) | `terraform validate`; moto plan |
| Lambda, batch ingest | `src/evsg/sources/` + `lambda.tf` (python3.13, arm64, DLQ, scoped IAM) | Verified locally; not deployed | `tests/test_sources_ingest.py` (20 tests, moto S3, fixtures) |
| S3 data lake bronze/silver/gold | `s3.tf`, `evsg/storage.py`, prefix layout in DATA_CONTRACT | Verified on moto; not deployed | `tests/test_aws_pipeline.py` |
| EC2 + Docker: Kafka | compose `kafka`, `kafka-init`, `news-poller`, `news-consumer` | Client path verified on a real-protocol broker; Apache Kafka image not run | `tests/test_kafka_broker.py` (librdkafka mock cluster) |
| EC2 + Docker: Spark | jobs 01-08, `evsg.aws_pipeline`, compose `pipeline` | Verified (local mode); image not built | full pipeline run; `tests/test_product_pipeline.py` |
| EC2 + Docker: MCP | `mcp_server/server.py` stdio + token HTTP, compose `mcp` | Verified locally | `tests/test_mcp_product_tools.py` |
| EC2 + Docker: dashboard | `dashboard/app.py`, compose `dashboard` (127.0.0.1) | Verified (headless, 6 pages) | `tests/test_playbook_dashboard_infra.py` |
| Glue crawler | `glue_athena.tf` (level 3, exclusions, security config), crawl on schema change | Start logic verified on moto; real crawl not run | `tests/test_aws_pipeline.py` |
| Athena | workgroup (SSE-S3, enforced, 100 MB), 8 saved queries | SQL verified with DuckDB on the same Parquet; AWS not run | DuckDB run (8/8 OK); `tests/test_infra_and_ops.py` |
| Guardrails | IAM roles only, no keys, TLS-only S3, budget, alarms, IMDSv2, no inbound | Statically verified | checkov 173 pass / 0 fail / 22 justified skips; tflint 0 issues; policy tests |

## Requirement checklist (master prompt section 3, "known gaps")

| # | Gap | Status | Evidence / where |
|---|---|---|---|
| 1 | Heartbeat Lambda | **Replaced** by real ingestion (GDELT, Open-Meteo, Comtrade); Excel files via initial load | `sources/`, `files.py`, tests |
| 2 | Terraform never applied | **Still not applied** (no account here). fmt/validate/tflint/checkov pass; moto plan = 60 resources | evidence files, DEPLOYMENT.md |
| 3 | Region | **ap-south-1 default**, configurable; Scheduler, Lambda runtime and pricing checked | variables.tf, DEPLOYMENT.md "Region choice" |
| 4 | Manual deployment | **Automated**: user data + host setup, S3 release + SSM deploy, initial load, pipeline run, smoke test | `scripts/`, `ssm.tf` |
| 5 | Disconnected services | **Connected**: Scheduler → Lambda → Bronze → SSM → Spark → Silver/Gold → Glue → Athena/MCP/dashboard | `aws_pipeline.py`, moto end-to-end test |
| 6 | Compose gaps | **Added** services, health checks, restart policies, memory limits, logs (awslogs), profiles, deploy command | `docker/`, `test_compose_publishes_ports_on_localhost_only` |
| 7 | MCP exposure | **Secured**: stdio default; HTTP only on 127.0.0.1 with token + DNS-rebinding protection via SSM tunnel | `server.py`, HTTP auth test |
| 8 | News | **Live GDELT adapter + poller**, rule-based classifier kept; no deep model (no labelled data) | `gdelt.py`, `gdelt_poller.py`, LIMITATIONS |
| 9 | Forecast target | Import-value FC-1 kept; **separate unit forecast FD-1** on (synthetic) daily history; never mixed | `demand_units.py`, tool caveats |
| 10 | Trade data limits | Stated in every trade answer; product mapping says when a product is not covered; Comtrade HS 850760 ingest added | tools caveats, LIMITATIONS |
| 11 | Heuristic scores | Labelled `heuristic`, "not a probability", formulas and weights in policy.toml and in each answer | METRICS.md, tools |
| 12 | 5,500 vs 13,000 | **Reconciled**: SG-1 (13,000/7,000) canonical; 5,500 shown to be illustrative; guard rejects it | METRICS.md, `test_docs.py` |

## Component status

| Area | Already present (v1.0) | Changed | New | Not verified on AWS |
|---|---|---|---|---|
| Public pipeline (VAHAN/TradeStat) | ✓ | `_save` writes one file per table | | |
| Source adapters + Lambda | heartbeat only | replaced | ✓ | live API calls, real Lambda |
| Synthetic OEM data | | | ✓ | |
| Spark jobs 01-08 + OEM checks | partial (public) | | ✓ | Spark in Docker on EC2 |
| S3 adapter + orchestrator | | | ✓ | real S3 / Glue |
| Kafka | producer/consumer logic | consumer hardened | follow consumer, poller, topic | Apache Kafka container |
| MCP | 7 tools stdio | labels, disruptions | 8 tools, HTTP auth | remote tunnel |
| Dashboard | 4 pages | | 2 pages, freshness | in container |
| Terraform | single main.tf | split, ap-south-1, scoped IAM | Scheduler, SSM docs, DLQ, alarms, saved queries | apply |
| Docker | Dockerfile, compose | locks, profiles, health | AWS override | image build |
| Scripts | | | bundle, deploy, load, run, smoke, host | on EC2 |
| Docs | 6 docs | rewritten | status, runbook, changelog, athena_sql | |

## Test evidence (exact commands)

| Command | Result |
|---|---|
| `pytest -q` (baseline, unmodified repository) | 100 passed in 88 s |
| `pytest -q` (this version) | **187 passed, 0 failed** in 5 min 8 s (`evidence/final_pytest.txt`) |
| `terraform fmt -check -recursive && terraform validate` | Success |
| `tflint` | 0 issues |
| `checkov -d infra/terraform --framework terraform` | 173 passed, 0 failed, 22 skipped (each with a written reason) |
| `terraform plan` against a local moto server | Plan: 60 to add, 0 to change, 0 to destroy |
| `docker compose ... config` (base, all profiles; with AWS override) | valid |
| `shellcheck -S warning scripts/*.sh scripts/ec2/*.sh` | clean |
| `scripts/bundle.sh` + `sha256sum -c` | 768 KB bundle, checksum OK, no secret or state files |
| `python -m evsg.pipeline all` | 21 checks, 0 errors, 2 known warnings; 21 Gold tables |
| Athena SQL in DuckDB on the Gold Parquet | 8/8 queries run |

## Blocked here, needs the owner's AWS account

1. `terraform apply` (after reviewing the plan and the cost table).
2. `scripts/initial_load.sh`, `scripts/deploy.sh`, `scripts/run_pipeline.sh`, `scripts/smoke_test.sh`.
3. Confirm the SNS subscription e-mail; optionally create the MCP token and Comtrade key parameters.
