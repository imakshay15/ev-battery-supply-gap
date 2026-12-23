#!/bin/bash
# Eurostat Comext monthly bulk files -> S3 bronze -> Spark -> silver/untrade/comext_trade/ (evsg.untrade.comext).
# Called by the <project>-untrade-comext SSM document. Shares the pipeline lock with the EV pipeline and the
# UN_TRADE run. Months already loaded are skipped, so a stopped run can simply be started again.
# Usage: evsg-untrade-comext.sh <months 1-36>
set -uo pipefail
source /etc/evsg/evsg.env
months="${1:-12}"
[[ "$months" =~ ^([1-9]|[12][0-9]|3[0-6])$ ]] || { echo "months must be 1-36"; exit 2; }
cd /opt/evsg/current 2>/dev/null || { echo "no release installed"; exit 2; }
free_gb=$(df -BG --output=avail /opt/evsg/data | tail -1 | tr -dc 0-9)
[ "${free_gb:-0}" -ge 4 ] || { echo "only ${free_gb} GB free on /opt/evsg/data; need 4 GB (one month at a time)"; exit 2; }
exec 9>/var/lock/evsg-pipeline.lock
if ! flock -w 1500 9; then echo "SKIPPED: another pipeline run is still active after 25 minutes"; exit 0; fi
export EVSG_DATA_ROOT=/opt/evsg/data
compose=(docker compose --project-name evsg -f docker/docker-compose.yml -f docker/docker-compose.aws.yml --env-file /etc/evsg/evsg.env)
echo "[comext] start $(date -u +%FT%TZ) months=$months"
"${compose[@]}" --profile jobs run --rm untrade python -m evsg.untrade.comext --months "$months"
rc=$?
echo "[comext] finished rc=$rc $(date -u +%FT%TZ)"
df -h /opt/evsg/data | tail -1
exit $rc
