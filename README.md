# EV battery and component supply-gap decision support (AWS big-data portfolio project)

**Sector:** Indian electric two-wheeler (E2W) manufacturing.
**Users:** procurement and supply-chain teams at EV makers.
**Question:** *Can we fulfil upcoming demand for a critical component (for example a BMS at Pune)? How big is the
supply gap, what drives the risk, and what should a buyer consider doing?*

The system combines **real public data** (VAHAN registrations, TradeStat battery imports, and, when deployed, live
GDELT news, Open-Meteo weather and UN Comtrade trade rows) with **synthetic OEM demo data** (demand, stock, suppliers,
purchase orders, port status) for six documented scenarios. It never presents synthetic data as real, and every
number carries a data-quality label: `real_verified`, `synthetic_demo`, `user_supplied_scenario`, `heuristic`, `no_data`.

## Key facts (real data, reproduced by the pipeline and checked by a test)

| Fact | Value |
|---|---|
| EV registrations 2020–2026, all vehicle types (VAHAN) | 10,840,647 |
| EV registrations in 2025 | 2,465,375 |
| Two-wheeler (non-transport) share of all EVs | 57.0% |
| Battery and accumulator imports 2025, 13 origin countries (TradeStat) | US$ 4,975 M |
| Same imports Jan–Sep 2026 | US$ 6,096 M |
| Growth, Jan–Sep 2026 against Jan–Sep 2025 | +71.7% |
| Share of the top origin (China) in Jan–Sep 2026 | 83.1% |
| Concentration in 2026 | HHI 6,957 (scale 0–10,000) |

Read these with [docs/LIMITATIONS.md](docs/LIMITATIONS.md): import data is **value**, not units, covers **13 downloaded
countries**, and the commodity label is broad ("accumulators and batteries").

## Architecture (AWS, `ap-south-1`)

```mermaid
flowchart LR
  subgraph Sources
    P[VAHAN + TradeStat workbooks<br/>initial load]:::real
    A[Open-Meteo, GDELT,<br/>UN Comtrade APIs]:::real
    S[Synthetic OEM data<br/>demand, stock, POs, ports]:::syn
  end
  EB[EventBridge Scheduler<br/>daily 06:30 IST] --> L[Lambda ingest<br/>stdlib + boto3]
  A --> L
  A -- GDELT poll --> K[(Kafka on EC2<br/>1 broker)]
  K --> C[Consumer<br/>commit after S3 write]
  P --> B
  S --> B
  L --> B[(S3 Bronze<br/>immutable + manifests)]
  C --> B
  L -- SSM Run Command --> X[EC2 Docker host<br/>PySpark local mode<br/>jobs 01-08]
  B --> X
  X --> V{Validation<br/>V00-V12, O01-O08}
  V -- ERROR --> Q[(S3 quarantine +<br/>quality report)]
  V -- pass --> G[(S3 Silver + Gold)]
  G --> GC[Glue crawler<br/>on schema change] --> AT[Athena<br/>scan-limited]
  G --> M[MCP server<br/>read-only tools] --> LLM[Local LLM client<br/>+ number guard]
  G --> D[Streamlit dashboard]
  classDef real fill:#e8f5e9; classDef syn fill:#fff3e0;
```

Full description: [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md). Every component above is **implemented and tested
locally**; the AWS deployment is **written, validated and simulated but not yet applied** to a real account (see
[docs/IMPLEMENTATION_STATUS.md](docs/IMPLEMENTATION_STATUS.md)).

## Quick start (local, no AWS)

```bash
python3.12 -m venv .venv && source .venv/bin/activate     # Python 3.11/3.12 and Java 17 or 21
pip install -r requirements-dev.lock.txt
python -m evsg.pipeline all        # bronze -> silver -> validate (21 checks) -> gold (public + product), ~1 min
pytest -q                          # 187 tests, about 5 minutes
streamlit run src/evsg/dashboard/app.py
python -m evsg.mcp_server.server   # MCP server on stdio (read-only tools)
```
(`PYTHONPATH=src` if you do not `pip install -e .`.) Gold tables and the validation report are already built in
`lake/gold/` and `output/`, so the dashboard opens at once.

## Deploy to AWS

Short version (details, prerequisites and expected output in [docs/DEPLOYMENT.md](docs/DEPLOYMENT.md)):
```bash
aws sso login --profile <you>; export AWS_PROFILE=<you>
cd infra/terraform && cp terraform.tfvars.example terraform.tfvars   # set budget_email
terraform init && terraform plan -out tfplan                         # review, then (your decision):
terraform apply tfplan
cd ../.. && scripts/initial_load.sh && scripts/deploy.sh && scripts/run_pipeline.sh && scripts/smoke_test.sh
```

From a Mac, `scripts/mac_deploy.sh` does all of this with checks (plan, type `apply`, release, smoke test), and
`scripts/mac_deploy.sh destroy` removes everything again (it lists what will be deleted and asks first).

## UN_TRADE big-data extension

The UN_TRADE project (Databricks notebooks, Kafka producer and consumer, UN Comtrade Lambda) runs on the same stack:
63 million rows in S3 (Eurostat Comext, 12 months, 60.5 M rows; UN Comtrade bulk 550,717 rows; VAHAN and TradeStat;
synthetic OEM tables and a 300,000-event procurement stream through Kafka), converted with Spark and queried with
Athena (Glue database `<project>_untrade`, 16 tables, each labelled public or synthetic). See
[docs/UNTRADE.md](docs/UNTRADE.md). The dashboard follows the visual system in [docs/DESIGN.md](docs/DESIGN.md) and
has a "Trade data lake" page with live Athena queries.

## Repository map

```
data/raw/            real VAHAN + TradeStat files + checksums      config/        policy.toml (weights, thresholds)
data/synthetic/      synthetic OEM tables (seed 42, stamped)         jobs/          Spark jobs 01-08 (runnable alone)
src/evsg/sources     source adapters + Lambda handler (Bronze)       athena_sql/    saved Athena queries
src/evsg/ingest      public Excel -> Bronze Parquet                  infra/terraform  AWS (S3, EC2, Lambda, Scheduler, SSM,
src/evsg/transform   public Silver and Gold (PySpark)                                 Glue, Athena, alarms, budget)
src/evsg/analytics   OEM Silver (job 01) and jobs 02-08              docker/        Dockerfile, compose (+ AWS override)
src/evsg/validation  checks V00-V12 and O01-O08                      scripts/       bundle, deploy, initial load, smoke,
src/evsg/metrics     SG-1, HHI, RS-1/RS-2, WX-1, ED-1, PD-1                         ec2/ host scripts
src/evsg/forecast    import-value (FC-1) and unit-demand (FD-1)      docs/          architecture, contract, metrics, limits,
src/evsg/news        rule-based event classifier                                    deployment, runbook, status
src/evsg/streaming   Kafka producer, consumer (to S3), GDELT poller  tests/         unit, integration, broker, moto-AWS,
src/evsg/storage.py  S3 <-> local sync; aws_pipeline.py orchestrator                infrastructure policy
src/evsg/mcp_server  14 read-only tools, stdio + token HTTP
src/evsg/dashboard   Streamlit app (7 pages)
src/evsg/ops         deployed-stack smoke test
src/evsg/untrade     UN_TRADE: staging, Kafka stream, Spark jobs, Comext
lambdas/             UN Comtrade Lambda (UN_TRADE)
```

## What is and is not finished

See [docs/IMPLEMENTATION_STATUS.md](docs/IMPLEMENTATION_STATUS.md) (status with evidence) and
[docs/LIMITATIONS.md](docs/LIMITATIONS.md). In short: everything runs and is tested in the build environment,
including Spark, the S3/Glue flow on a moto simulation and the Kafka client path against a real-protocol broker.
**Not yet done:** `terraform apply` on a real account, a run of the Apache Kafka Docker image, and live calls to the
public APIs (blocked in the build environment). The demand, stock and supplier data are synthetic. Risk scores are
heuristics, not probabilities.
