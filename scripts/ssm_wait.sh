#!/usr/bin/env bash
# Wait for an SSM command and print its status and output.
# Usage: scripts/ssm_wait.sh <region> <command-id> <instance-id> [max-minutes, default 20]
set -euo pipefail
region=$1; cmd=$2; inst=$3; minutes=${4:-20}
for _ in $(seq 1 $((minutes * 12))); do
  st=$(aws ssm get-command-invocation --region "$region" --command-id "$cmd" --instance-id "$inst" --query Status --output text 2>/dev/null || echo Pending)
  case "$st" in Success|Failed|Cancelled|TimedOut|Cancelling) break ;; esac
  sleep 5
done
aws ssm get-command-invocation --region "$region" --command-id "$cmd" --instance-id "$inst" \
  --query '{Status:Status,ExitCode:ResponseCode,Output:StandardOutputContent,Errors:StandardErrorContent}' --output yaml
[ "$st" = "Success" ]
