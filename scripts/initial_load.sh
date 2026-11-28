#!/usr/bin/env bash
# Load the static inputs into S3 Bronze with manifests (run once, and again after a new download):
#   VAHAN + TradeStat workbooks (data/raw, real) and the synthetic OEM tables (data/synthetic).
# Re-running with unchanged files is a no-op (content-addressed run ids). Needs boto3 and AWS credentials.
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"
BUCKET="${1:-$(terraform -chdir=infra/terraform output -raw lake_bucket)}"
export PYTHONPATH=src
python -m evsg.sources.files public --root data/raw --bucket "$BUCKET"
python -m evsg.sources.files synthetic --root data/synthetic --bucket "$BUCKET"
