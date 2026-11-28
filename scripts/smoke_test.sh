#!/usr/bin/env bash
# End-to-end checks against the deployed stack (S3, Lambda, host containers, Kafka, Spark, pipeline,
# Glue, Athena, MCP, dashboard). Prints PASS/FAIL per check; exit code 1 if anything failed.
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"
export PYTHONPATH=src
python -m evsg.ops.smoke --tf-dir infra/terraform "$@"
