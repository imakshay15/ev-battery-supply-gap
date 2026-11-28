#!/bin/bash
# Run the pipeline once inside the app image: S3 Bronze -> Spark -> S3 Silver/Gold -> Glue crawler.
# Called by the evsg-run-pipeline SSM document (after an ingest) and by evsg-pipeline-on-boot.service.
# A lock stops two runs at the same time. Exit code: 0 ok, 1 validation blocked Gold, 2 error.
set -uo pipefail
source /etc/evsg/evsg.env
run_id="${1:-manual}"
[ "$run_id" = "boot" ] && run_id="boot-$(date -u +%Y%m%dT%H%M%SZ)"
[[ "$run_id" =~ ^[A-Za-z0-9._-]{1,64}$ ]] || { echo "bad run id"; exit 2; }
cd /opt/evsg/current 2>/dev/null || { echo "no release installed"; exit 0; }
exec 9>/var/lock/evsg-pipeline.lock
if ! flock -n 9; then echo "SKIPPED: another pipeline run is active"; exit 0; fi
export EVSG_DATA_ROOT=/opt/evsg/data
echo "[pipeline] run $run_id start $(date -u +%FT%TZ)"
docker compose --project-name evsg -f docker/docker-compose.yml -f docker/docker-compose.aws.yml --env-file /etc/evsg/evsg.env \
  --profile jobs run --rm pipeline python -m evsg.aws_pipeline --run-id "$run_id"
rc=$?
echo "[pipeline] run $run_id finished rc=$rc $(date -u +%FT%TZ)"
exit $rc
