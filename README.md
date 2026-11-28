# EV battery supply-gap decision support

**Sector:** Indian electric two-wheeler (E2W) manufacturing.
**Users:** procurement and supply-chain teams at EV makers.
**Problem:** The battery is the part most exposed to imports. If battery supply arrives late, the line stops.
Teams today check many sources by hand. This project answers one question with evidence:

> *Can we cover the next period of battery demand? How big is the gap? What should we do, and how much can we trust the answer?*

It combines **real public data** (VAHAN registrations, TradeStat battery imports) with the **numbers a manufacturer
supplies** (demand, stock, shipments, lead time). It never invents a number. Every answer says where each number came from.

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

Read these with the limits in [docs/LIMITATIONS.md](docs/LIMITATIONS.md): the import data is in **value**, not units, covers
**13 downloaded countries**, and the commodity label is broad ("accumulators and batteries").

## How it works

```mermaid
flowchart LR
  A[VAHAN and TradeStat Excel files] --> B[Bronze: raw as received]
  B --> C[Silver: typed, deduplicated, quarantine]
  C --> D{Validation: 13 tie-out checks}
  D -- ERROR --> X[Stop. No gold tables]
  D -- pass --> E[Gold: decision tables]
  E --> F[7 read-only tools - MCP server]
  E --> G[Dashboard]
  F --> H[Local LLM explains]
  H --> I[Number guard]
  N[News stream - Kafka] --> J[Spark Structured Streaming + classifier] --> K[Disruption events] --> F
```

* **Bronze, silver, gold** are the three data layers. Bronze keeps the raw file as received. Silver cleans and types it. Gold holds the small tables people use.
* **Validation** proves the data agrees with itself before anyone sees it (for example, every maker's state numbers add up to its printed total).
* **MCP tools** are the only way an LLM reaches the data. They are read-only. Each answer carries its source, data quality, formula and caveats.
* **Number guard** checks that every number in an LLM's answer appears in a tool result.

## Quick start

```bash
python -m venv .venv && source .venv/bin/activate         # Python 3.11+ and Java 17 or 21 are needed
pip install -r requirements-dev.txt
python -m evsg.pipeline all        # bronze -> silver -> validate -> gold   (about 1 minute)
pytest -q                          # about 2 minutes
streamlit run src/evsg/dashboard/app.py
python -m evsg.mcp_server.server   # MCP server on stdio
```

Gold tables and the validation report are already built in `lake/gold/` and `output/`, so the dashboard opens at once.

Connect an MCP client (for example a local LLM front end):

```json
{ "mcpServers": { "ev-supply-gap": { "command": "python", "args": ["-m", "evsg.mcp_server.server"],
  "env": { "EVSG_LAKE_DIR": "/path/to/ev-supply-gap/lake", "EVSG_OUTPUT_DIR": "/path/to/ev-supply-gap/output",
           "PYTHONPATH": "/path/to/ev-supply-gap/src" } } } }
```

## What makes it reliable

| Practice | Where |
|---|---|
| Raw files are fingerprinted. A changed file stops the pipeline. | `data/raw/MANIFEST.sha256`, check V00 |
| 13 tie-out checks (ERROR stops the build, WARN is shown everywhere) | `src/evsg/validation/checks.py`, [VALIDATION_REPORT](docs/VALIDATION_REPORT.md) |
| Pipeline numbers equal an **independent** pandas calculation from the raw files | `tests/reference.py`, `tests/test_pipeline_e2e.py` |
| **Mutation tests**: break the data on purpose and prove the right check fails | `tests/test_validation_checks.py` |
| A tampered raw file makes the whole pipeline refuse to build gold | `test_pipeline_stops_when_raw_data_is_tampered` |
| Hand-calculated cases for every formula | `tests/test_supply_gap.py` |
| Forecast chosen by rolling backtest, not by hope | `src/evsg/forecast/baseline.py` |
| Every tool answer states `data_quality` (real, scenario, heuristic, no data) | `src/evsg/mcp_server/tools.py` |
| Missing data is reported as missing, never replaced by a guess | `risk_score`, `get_disruptions` |
| Infrastructure policy tests (no open ports, no wildcard IAM, no secrets) | `tests/test_playbook_dashboard_infra.py` |
| Same-run documents cannot go stale: the numbers above are tested | `tests/test_docs.py` |

## Repository map

```
data/raw/            real input files + checksums        config/       policy.toml, scenario example
src/evsg/ingest      bronze (Excel -> Parquet)           docs/         architecture, contract, metrics, limits
src/evsg/transform   silver and gold (PySpark)           infra/terraform   AWS (S3, EC2, Lambda, Glue, Athena)
src/evsg/validation  tie-out checks and report           docker/       Dockerfile, compose
src/evsg/metrics     supply gap, HHI, risk score         tests/        100 tests
src/evsg/forecast    baselines and backtest
src/evsg/news        rule-based event classifier
src/evsg/streaming   Kafka producer, consumer, S3 upload, Spark stream
src/evsg/mcp_server  tools and MCP server
src/evsg/agent       number guard and report playbook
src/evsg/dashboard   Streamlit app
```

## What is and is not finished

See [docs/LIMITATIONS.md](docs/LIMITATIONS.md). In short: the data pipeline, checks, formulas, tools, dashboard and tests
are built and **tested here**. The Kafka broker path, Docker images and AWS deployment are **written but not run** in the
build environment. The **deep-learning news classifier is not built** (the rule-based classifier is version 1).
Deployment steps: [docs/DEPLOYMENT.md](docs/DEPLOYMENT.md).
