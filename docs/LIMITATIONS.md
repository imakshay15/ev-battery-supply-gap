# What is verified, what is not, and what the data cannot say

## Verified in the build environment (Python 3.12, Java 21, PySpark 4)
* Bronze, silver, validation and gold ran on the real files; the full test suite passes.
* Pipeline numbers equal an independent calculation from the raw files.
* Mutation tests prove the checks catch broken data; a tampered raw file stops the pipeline.
* Supply gap, HHI, risk score, forecast backtest, event classifier and number guard have hand-calculated tests.
* MCP tools run (called directly and through the MCP server object). The dashboard runs on all four pages (headless test).
* Kafka producer and consumer **logic** is tested with fake clients. The Spark Structured Streaming job is tested with the file source.
* Terraform files parse, and policy tests check the text (no open inbound, no wildcard allow, no secrets).

## Written but NOT run here (no Docker, Terraform, AWS or Kafka broker in the build environment)
* Running Kafka with real brokers (`docker/docker-compose.yml`, `streaming/cli.py`, Spark Kafka source).
* Building the Docker image.
* `terraform validate`, `plan` and `apply`, and everything on AWS.
* The Ollama call in `agent/playbook.py`.
Run the commands in [DEPLOYMENT.md](DEPLOYMENT.md) and treat the first failure as a bug report.

## Not built
* **Deep-learning news classifier.** Version 1 is rule-based. There is no labelled news data in the project, and no live GDELT connector.
  The `EventClassifier` protocol is where a trained model plugs in. Do not call this component "deep learning" until one is trained and evaluated.
* **Demand forecast in units.** Only yearly registrations exist. A unit forecast needs monthly registrations or the manufacturer's own plan. The forecast here is for import **value**.
* **Real manufacturer inputs.** Stock, in-transit units, lead times and demand are supplied by the user. The example scenario comes from the project plan, not from a company.

## What the real data cannot say
* TradeStat gives **value (US$)**, not quantity. Price changes look like volume changes.
* Only **13 origin countries** were downloaded. Shares are shares of these, not of all India imports. HHI is for these 13.
* The commodity label is **"accumulators and batteries"**. It includes lead-acid and other batteries, not only lithium-ion cells or packs.
* Concentration is by origin country. It is **not** the share of supply that is imported (that needs domestic production data).
* Imports end in **September 2026**. 2026 has 9 months, so compare the same months of other years (the like-for-like table does this). 2026 registrations may also be partial.
* VAHAN maker totals include every vehicle type a maker registered. Two-, three- and four-wheelers are mixed.
* No component-level trade data (cells, motors, magnets, controllers) is included.

## Heuristics (not measurements)
* The risk score weights, the concentration threshold (0.60) and the disruption scale are design choices in `config/policy.toml`. They are not calibrated against outcomes.
* The risk score and disruption score are **not probabilities**.
* The forecast is chosen by its backtest, on the same data it is evaluated on. Treat the error figures as optimistic.
