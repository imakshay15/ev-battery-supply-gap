# Changelog


## 1.3.0 — Dashboard redesign (2026-12-07)
- New visual system after `docs/DESIGN.md`: white and parchment canvases, one near-black hero tile per page,
  a single blue accent (#0066cc), system SF Pro type with tight display tracking, hairline cards, no shadows.
  Streamlit theme in `docker-compose.yml` (STREAMLIT_THEME_*), the rest in `src/evsg/dashboard/theme.py`.
- Comtrade Lambda: a run that would pass Lambda's 15-minute limit stops two minutes early, records where it
  stopped and continues in a new invocation (counts carried over; final manifest status "complete").
- EC2: `associate_public_ip_address` is ignored after creation. A stopped instance reports it as false, so a plan
  made while the host was stopped replaced the server (happened on 2026-12-06 and 2026-12-07).
- UN_TRADE Spark job: column names stay unique after snake_case (the Comtrade Lambda CSVs hold both
  `partnerISO` from the API and its own `partner_iso`; the API one becomes `partner_iso_api`).
- `scripts/mac_deploy.sh final`: release, Comtrade Lambda, UN_TRADE tables, Comext, EV smoke test and lake
  verification in one run that stops at the first failure.
- Disruption features: the news window ends today (never before the OEM as-of date; `EVSG_NEWS_AS_OF` for
  repeatable runs) instead of on the synthetic OEM date, and the table records `headlines_checked`. The dashboard
  says "news is loaded, N headlines checked, none matched" instead of "no news is loaded" when that is the case.
- New page "Trade data lake": UN_TRADE row counts, GB in S3 and live Athena queries (EU imports by month, EU
  lithium-ion battery imports by partner, the synthetic procurement stream), cached for six hours. Works on the
  AWS host only; elsewhere it says so instead of showing numbers.

## 1.2.0 — UN_TRADE_BIG_DATA on the same host (2026-12-06)
- `src/evsg/untrade/`: the Databricks project runs on the EC2 host. `prepare.py` stages allow-listed data only
  (no code, notes, `.env` or key files; credential-pattern scan), `stream.py` replays the procurement CSV through a
  Kafka topic into `bronze/untrade/procurement_stream/`, `spark_job.py` ports the bronze/silver notebooks to Spark
  local mode, `run.py` publishes `silver/untrade/<table>/` and registers the tables in the Glue database
  `<project>_untrade` with each table's data origin (public or SYNTHETIC).
- `lambdas/untrade_comtrade/`: the project's UN Comtrade Lambda, writing under `bronze/untrade/comtrade_api/`, monthly.
- Terraform `untrade.tf`: Glue database, SSM document `<project>-untrade-run`, Lambda + schedule + error alarm,
  saved Athena queries. Host IAM: write `bronze/untrade/procurement_stream/`, create/update tables in the untrade
  database only.
- `scripts/mac_deploy.sh untrade-upload | untrade-run | untrade-comtrade | untrade-verify`.
- `src/evsg/untrade/comext.py`: Eurostat Comext monthly bulk files (EU trade, every CN8 product x partner), downloaded
  by the host straight into `bronze/untrade/comext/` (7z + extracted CSV, ~400 MB per month), Spark to
  `silver/untrade/comext_trade/period=YYYYMM/`, Glue table with partition projection; SSM document
  `<project>-untrade-comext`, `scripts/mac_deploy.sh untrade-comext [months]`. Athena scan limit raised to 2 GiB.
- `consume_to_sink` can gzip objects and take a quarantine prefix; `scripts/bundle.sh` also ships new files that git
  does not ignore.
## 1.1.2 — deploy fixes (2026-11-30)
- `catalog_mode` ("crawler" | "direct"): accounts where Glue crawlers are denied register the Gold tables directly
  from the Parquet schema (no crawler, no security configuration; IAM limited to the Gold database).
- `scripts/mac_deploy.sh`: guided deployment from macOS (tools, `aws login`, plan, typed approval, deploy, smoke test).
- `scripts/bundle.sh`: ships git-tracked files from the working tree (still never untracked/ignored files); no macOS
  `._` metadata entries; works without GNU `sha256sum`.

## 1.1.0 — AWS MVP (2026-11-28)

From local prototype to a deployable, testable AWS project. Nothing existing was removed except the heartbeat Lambda
placeholder and the single-file Terraform (split by concern). Public-data numbers and their tests are unchanged.

### Ingestion
* `src/evsg/sources/`: source-adapter interface, stdlib HTTP client (timeouts, retries with backoff, Retry-After,
  per-host rate limit, Lambda deadline), adapters for **GDELT DOC 2.0**, **Open-Meteo** and **UN Comtrade**
  (keyless preview or key from Parameter Store), response-shape validation.
* Real **Lambda handler** replaces the heartbeat: per-source isolation, immutable Bronze writes with S3
  `If-None-Match: *`, success/error manifests (source, URL without secrets, retrieval time, SHA-256, record counts,
  licence, provenance), stable run ids from the scheduled time, retries redo only failed sources, SSM pipeline trigger.
* `evsg.sources.files`: content-addressed **initial load** of the VAHAN/TradeStat workbooks and synthetic tables.
* `evsg.synthetic.generate`: deterministic **synthetic OEM data** (6 products, 3 plants, 13 fictional suppliers,
  demand, stock, POs, ports, weather), six demo scenarios, every row stamped `synthetic_demo`.

### Processing
* Spark **jobs 01-08** (`src/evsg/analytics/`, runnable scripts in `jobs/`): OEM Silver with explicit schemas,
  `_corrupt_record` capture, quarantine with reasons, FK checks, location standardisation, real-over-synthetic
  weather merge, GDELT + Kafka news de-duplication, Comtrade rows; demand features + **FD-1 unit forecast** by
  backtest; inventory coverage; supplier performance; trade dependency + product trade map; disruption events and
  DS-1 features; port and WX-1 weather features; **`gold_product_supply_risk`** (SG-1 in Spark, RS-2, drivers, actions).
* OEM validation **O01-O08**; any ERROR in public or OEM checks blocks every Gold table.
* `evsg.storage` (S3 pull of complete runs only, publish with sync semantics) and `evsg.aws_pipeline`
  (pull → build → publish → crawl only on Gold schema change).

### Streaming
* Continuous **Kafka → S3 consumer** (offset-range object keys, commit after durable write, poison-message quarantine,
  SIGTERM flush), **GDELT poller** producer, explicit topic creation (3 partitions, 7-day retention), idempotent producer.
* Fixed: the batch consumer crashed on a message without `event_id`; the follow-mode flush timer started at
  consumer start instead of the first message. Both found by the new real-protocol broker tests.

### Serving
* MCP: 8 new read-only product tools (`list_products`, `get_product_demand`, `get_inventory_status`, `get_port_status`,
  `get_supply_risk`, `calculate_product_supply_gap` with validated what-if inputs, `get_alternative_supplier`,
  `get_local_disruptions`), `synthetic_demo`/`heuristic` labels, optional product mapping in `get_trade_dependency`.
* MCP HTTP transport with mandatory bearer token (Parameter Store), FastMCP DNS-rebinding protection, localhost only;
  `sync_gold` for a laptop stdio setup.
* Dashboard: "Product supply risk" and "Disruptions, ports and weather" pages, freshness and ingestion-run table.

### Infrastructure
* Terraform split into `s3.tf`, `ec2.tf`, `lambda.tf`, `scheduler.tf`, `ssm.tf`, `glue_athena.tf`, `monitoring.tf`;
  AWS provider `~> 6.0`; default region **ap-south-1**; `force_destroy` default **false**; prefix-scoped IAM; Bronze never
  expires; TLS ≥ 1.2 policy; ACLs disabled; IMDSv2 with hop limit 2; standard CPU credits; t3a.large; EventBridge
  Scheduler (Asia/Kolkata) for ingest, Comtrade and nightly stop; SSM documents with parameter patterns; Lambda
  python3.13 arm64 with DLQ; Glue table-level config and exclusions; Athena 100 MB limit and saved queries; SNS alarms;
  budget at 50/80/100%.
* Docker: lock-file installs, non-root, compose with Kafka/poller/consumer/dashboard/MCP/pipeline profiles, health
  checks, restart policies, memory limits, log rotation, `127.0.0.1` ports, AWS override with CloudWatch logs.
* Scripts: EC2 host setup (checksum-verified Compose), deploy (S3 release + SSM), pipeline run, stack control,
  bundle (git archive), initial load, smoke test (`evsg.ops.smoke` + host checks).

### Docs and tests
* New `docs/IMPLEMENTATION_STATUS.md`, `docs/RUNBOOK.md`, `athena_sql/`; rewritten architecture, contract, metrics
  (with the 5,500 reconciliation), limitations and deployment (cost, region, cleanup).
* Tests grew from 100 to 187 (all passing): sources and Lambda (moto S3), product pipeline and scenarios, S3→Spark→Glue
  end-to-end on moto, Kafka against a TCP mock cluster, product MCP tools and HTTP auth, infrastructure policy, docs.

## 1.0.0 — local prototype
Public-data pipeline (VAHAN, TradeStat), 13 tie-out checks, Gold tables, SG-1/HHI/RS-1, import-value forecast,
rule-based classifier, Kafka logic with fake clients, MCP server (7 tools), number guard, dashboard, Terraform draft.
