#!/bin/bash
# Idempotent host setup (Amazon Linux 2023): Docker, the Compose plugin (checksum-verified), folders and
# systemd units. Safe to run again: the deploy SSM document runs it before every deploy.
set -euo pipefail
source /etc/evsg/evsg.env

if ! command -v docker >/dev/null; then dnf install -y docker; fi
systemctl enable --now docker

plugin=/usr/local/lib/docker/cli-plugins/docker-compose
want="$COMPOSE_VERSION"
have="$($plugin version --short 2>/dev/null || true)"
if [ "v${have#v}" != "$want" ]; then
  tmp=$(mktemp)
  curl -fsSL "https://github.com/docker/compose/releases/download/$want/docker-compose-linux-x86_64" -o "$tmp"
  echo "$COMPOSE_SHA256  $tmp" | sha256sum -c - || { echo "Compose checksum mismatch: refusing to install"; rm -f "$tmp"; exit 1; }
  install -D -m 0755 "$tmp" "$plugin" && rm -f "$tmp"
fi

mkdir -p /opt/evsg/releases /opt/evsg/data/lake /opt/evsg/data/output /opt/evsg/data/events
chown -R 1000:1000 /opt/evsg/data          # the containers run as uid 1000, not root

cat > /etc/systemd/system/evsg-stack.service <<'UNIT'
[Unit]
Description=EV supply-gap containers (Kafka, consumer, poller, dashboard, MCP)
After=docker.service network-online.target
Requires=docker.service
[Service]
Type=oneshot
RemainAfterExit=yes
ExecStart=/opt/evsg/bin/evsg-stack.sh up
ExecStop=/opt/evsg/bin/evsg-stack.sh down
TimeoutStartSec=600
[Install]
WantedBy=multi-user.target
UNIT

cat > /etc/systemd/system/evsg-pipeline-on-boot.service <<'UNIT'
[Unit]
Description=Run the EV supply-gap pipeline once after boot (catches up on Bronze data that arrived while stopped)
After=evsg-stack.service
Requires=evsg-stack.service
[Service]
Type=oneshot
ExecStart=/opt/evsg/bin/evsg-run-pipeline.sh boot
TimeoutStartSec=3000
[Install]
WantedBy=multi-user.target
UNIT

systemctl daemon-reload
systemctl enable evsg-stack.service evsg-pipeline-on-boot.service
echo "[host-setup] docker $(docker --version | cut -d' ' -f3) compose $($plugin version --short)"
