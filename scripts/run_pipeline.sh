#!/usr/bin/env bash
# Run the pipeline on the EC2 host now (same SSM document the ingest Lambda uses) and wait for the result.
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"
tf() { terraform -chdir=infra/terraform output -raw "$1"; }
REGION=$(tf region); INSTANCE=$(tf ec2_instance_id); DOC=$(tf run_pipeline_document); LOG=$(tf ssm_log_group)
RUN_ID="${1:-manual-$(date -u +%Y%m%dT%H%M%SZ)}"
CMD=$(aws ssm send-command --region "$REGION" --document-name "$DOC" --instance-ids "$INSTANCE" \
  --parameters "runId=$RUN_ID" --cloud-watch-output-config "CloudWatchOutputEnabled=true,CloudWatchLogGroupName=$LOG" \
  --query Command.CommandId --output text)
echo "pipeline run $RUN_ID (command $CMD)"
scripts/ssm_wait.sh "$REGION" "$CMD" "$INSTANCE"
