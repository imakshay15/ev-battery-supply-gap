# What is verified, what is not, and what the data cannot say

## Verified in the build environment (Python 3.12, Java 21, PySpark 4.3, Terraform 1.17.2, AWS provider 6.73)
* Full pipeline on the real public files and the synthetic OEM tables: 21 checks, 0 errors, 2 known warnings.
* Pipeline numbers equal an independent pandas calculation from the raw files; Spark SG-1 equals the Python SG-1 for
  every product row; Spark WX-1 equals the Python WX-1.
* Mutation tests: broken public or OEM data is caught, quarantined and blocks every Gold table.
* Ingestion: adapters, retries, rate limits, deadline, idempotent conditional writes, per-source failure isolation and
  the Lambda handler, against **format fixtures** and **moto** S3 (not live APIs).
* S3 Bronze → Spark → S3 Silver/Gold/quarantine/reports → Glue crawler start, on **moto** S3 and Glue.
* Kafka producer/consumer/poller with the real `confluent_kafka` clients over TCP against **librdkafka's built-in mock
  cluster** (3 brokers, real wire protocol, consumer groups, committed offsets), including crash-before-commit replay.
* MCP tools (stdio and the HTTP transport with token check and DNS-rebinding protection), number guard, dashboard
  (all six pages, headless).
* Terraform `fmt`, `validate`, tflint (0 issues), checkov (173 passed, 0 failed, 22 documented skips), and a
  `terraform plan` of 60 resources against a moto server.
* Docker Compose files (`config`), shell scripts (`bash -n`, shellcheck), the release bundle and its checksum.

## Written but NOT run here (no AWS account, no Docker Hub, no access to the public APIs from the build environment)
* `terraform apply` on a real account (the moto apply created 17 of 60 resources, then stalled on the S3 bucket and
  Budgets waiters; that is a simulator limitation and proves nothing either way).
* The Docker image build and the Apache Kafka 3.9.1 broker container (`docker/docker-compose.yml`).
* Live calls to Open-Meteo, GDELT and UN Comtrade (interfaces checked against their documentation; shapes tested with
  fixtures written for the tests).
* The SSM documents, the EC2 bootstrap, CloudWatch container logs, the Glue crawler on real Parquet, Athena queries
  in AWS (the SQL was run with DuckDB on the same Parquet files), the budget and alarms.
* The Ollama call in `agent/playbook.py`.
Run `scripts/smoke_test.sh` after deployment and treat the first FAIL as a bug report.

## Not built (on purpose)
* **Deep-learning news classifier.** Version 1 is rule-based. There is no labelled news data, so a trained model could
  not be evaluated honestly. The `EventClassifier` protocol is where a trained model plugs in.
* **LSTM/TFT forecasting.** About two years of synthetic daily history per series and ~70 real monthly import points do
  not justify deep models; FD-1 and FC-1 pick simple models by backtest.
* **Production high availability.** One EC2 host, one Kafka broker (replication factor 1), single-node Spark.

## What the data cannot say
* **OEM data is synthetic.** Demand, stock, suppliers, purchase orders, shipments and port status are generated
  (seed 42) with fictional suppliers. Supply gaps and risk scores for products describe the demo scenarios, not any company.
* **Trade data is value, not quantity.** TradeStat gives US$ and Rs value. Price changes look like volume changes.
* **13 origin countries only.** Shares and HHI are among the downloaded countries, not all Indian imports.
* **Broad commodity.** "Accumulators and batteries" includes lead-acid and other batteries; it does not prove
  lithium-ion-cell dependency. Comtrade HS 850760 (lithium-ion) rows are ingested when deployed, but the preview API
  is limited to 500 rows per call and months arrive with a delay.
* **Concentration ≠ import dependency.** It is the share by origin country, not the share of supply that is imported.
* **Forecast targets differ.** FC-1 forecasts import VALUE of a commodity; FD-1 forecasts component UNITS from
  (synthetic) plant history. Neither is a forecast of a real manufacturer's demand.
* **VAHAN maker totals mix vehicle types**, and 2026 registrations and imports are partial years.
* **Weather alerts.** Open-Meteo gives rainfall and wind, not official flood/cyclone alerts; with real weather WX-1
  uses only the rainfall and wind thresholds.
* **News coverage.** The rule-based classifier can miss or mislabel events and only recognises listed locations.
* **Synthetic "today".** The demo world is anchored at 2026-11-27. When deployed later, regenerate the synthetic data
  with `--reference-date <today>` (or set `EVSG_AS_OF`) so live news and weather line up with the stock data.

## Heuristics (not measurements)
* RS-1, RS-2, DS-1, SV-1, WX-1 and PD-1 thresholds and weights are design choices in `config/policy.toml`, not
  calibrated against outcomes. Scores are **not probabilities**.
* Forecast backtests are run on the same series they are chosen on; treat the WAPE figures as optimistic.
