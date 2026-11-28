#!/bin/bash
# Start/stop the long-running containers. Profiles: 'streaming' if enabled in Terraform, 'mcp' only when
# the bearer token exists in Parameter Store (the MCP server refuses to start without one).
set -euo pipefail
source /etc/evsg/evsg.env
cd /opt/evsg/current 2>/dev/null || { echo "no release installed (run scripts/deploy.sh)"; exit 0; }
profiles="${EVSG_STREAMING:-}"
if aws ssm get-parameter --name "$EVSG_MCP_TOKEN_PARAM" --region "$AWS_REGION" >/dev/null 2>&1; then
  profiles="${profiles:+$profiles,}mcp"
fi
export COMPOSE_PROFILES="$profiles" EVSG_DATA_ROOT=/opt/evsg/data
compose=(docker compose --project-name evsg -f docker/docker-compose.yml -f docker/docker-compose.aws.yml --env-file /etc/evsg/evsg.env)
case "${1:-up}" in
  up)    "${compose[@]}" up -d --remove-orphans; "${compose[@]}" ps ;;
  down)  "${compose[@]}" down ;;
  ps)    "${compose[@]}" ps ;;
  build) "${compose[@]}" build ;;
  *)     echo "usage: $0 up|down|ps|build"; exit 2 ;;
esac
