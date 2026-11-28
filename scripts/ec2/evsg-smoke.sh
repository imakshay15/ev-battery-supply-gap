#!/bin/bash
# Host-side checks, run through SSM by evsg.ops.smoke: containers, Kafka round trip, Spark, dashboard, MCP auth.
set -uo pipefail
source /etc/evsg/evsg.env
cd /opt/evsg/current || { echo "FAIL release: none installed"; exit 1; }
c=(docker compose --project-name evsg -f docker/docker-compose.yml -f docker/docker-compose.aws.yml --env-file /etc/evsg/evsg.env)
fail=0
check() { if eval "$2" >/tmp/evsg-smoke.out 2>&1; then echo "PASS $1"; else echo "FAIL $1: $(tail -3 /tmp/evsg-smoke.out | tr '\n' ' ')"; fail=1; fi; }
check "containers" "${c[*]} ps --format '{{.Service}} {{.State}} {{.Health}}' | tee /dev/stderr | grep -q dashboard"
check "dashboard health" "curl -fsS --max-time 5 http://127.0.0.1:8501/_stcore/health"
if "${c[@]}" ps --services --status running | grep -q '^mcp$'; then
  check "mcp rejects missing token" "test \"\$(curl -s -o /dev/null -w '%{http_code}' -X POST http://localhost:8765/mcp)\" = 401"
else
  echo "SKIP mcp: token parameter not set (aws ssm put-parameter --name \$EVSG_MCP_TOKEN_PARAM ...)"
fi
if "${c[@]}" ps --services --status running | grep -q '^kafka$'; then
  check "kafka round trip" "${c[*]} run --rm --no-deps -e KAFKA_BOOTSTRAP_SERVERS=kafka:9092 news-consumer python -c \"
import json,time,uuid
from confluent_kafka import Producer,Consumer
t='smoke.test'; v=uuid.uuid4().hex
p=Producer({'bootstrap.servers':'kafka:9092'}); p.produce(t,value=v.encode()); assert p.flush(15)==0
c=Consumer({'bootstrap.servers':'kafka:9092','group.id':'smoke-'+v,'auto.offset.reset':'earliest'}); c.subscribe([t])
end=time.time()+30
while time.time()<end:
    m=c.poll(1)
    if m and not m.error() and m.value().decode()==v: print('ok'); break
else: raise SystemExit('message not received')
\""
else
  echo "SKIP kafka: streaming profile not running"
fi
check "spark local mode" "${c[*]} --profile jobs run --rm --no-deps pipeline python -c 'from evsg.spark import get_spark; assert get_spark().range(1000).count()==1000; print(\"ok\")'"
exit $fail
