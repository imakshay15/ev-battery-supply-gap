#!/bin/bash
# UN_TRADE run inside the app image: procurement CSV -> Kafka -> S3 Bronze, Spark Bronze -> Silver, Glue tables.
# Called by the <project>-untrade-run SSM document. Shares the pipeline lock, so it never runs at the same
# time as the EV pipeline (both use Spark with a 2 GB driver on one host).
# Usage: evsg-untrade-run.sh <run-id> [yes|no]   (yes = reuse the newest stream in S3, no Kafka replay)
set -uo pipefail
source /etc/evsg/evsg.env
run_id="${1:-manual}"
skip="${2:-no}"
[[ "$run_id" =~ ^[A-Za-z0-9._-]{1,64}$ ]] || { echo "bad run id"; exit 2; }
[[ "$skip" =~ ^(yes|no)$ ]] || { echo "second argument must be yes or no"; exit 2; }
cd /opt/evsg/current 2>/dev/null || { echo "no release installed"; exit 2; }
exec 9>/var/lock/evsg-pipeline.lock
if ! flock -w 1500 9; then echo "SKIPPED: another pipeline run is still active after 25 minutes"; exit 0; fi
export EVSG_DATA_ROOT=/opt/evsg/data
compose=(docker compose --project-name evsg -f docker/docker-compose.yml -f docker/docker-compose.aws.yml --env-file /etc/evsg/evsg.env)
args=(--run-id "$run_id")
if [ "$skip" = "yes" ]; then
  args+=(--skip-stream)
else
  # the stream needs the Kafka broker of the long-running stack (streaming profile)
  if ! "${compose[@]}" --profile streaming ps --status running --services 2>/dev/null | grep -qx kafka; then
    echo "Kafka is not running (enable_streaming=false or the stack is down). Start it with: /opt/evsg/bin/evsg-stack.sh up"
    echo "or run with skipStream=yes to reuse the newest stream already in S3."
    exit 2
  fi
fi
echo "[untrade] run $run_id start $(date -u +%FT%TZ) skip_stream=$skip"
"${compose[@]}" --profile jobs run --rm untrade python -m evsg.untrade.run "${args[@]}"
rc=$?
echo "[untrade] run $run_id finished rc=$rc $(date -u +%FT%TZ)"
df -h /opt/evsg/data | tail -1
exit $rc
