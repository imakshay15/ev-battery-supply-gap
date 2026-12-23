#!/bin/bash
# Install release <version> (or 'current') from s3://$LAKE_BUCKET/deployments/releases/<version>/, verify
# its SHA-256, switch /opt/evsg/current to it, rebuild the image and restart the stack. Keeps 3 releases.
set -euo pipefail
source /etc/evsg/evsg.env
v="${1:-current}"
if [ "$v" = "current" ]; then
  v="$(aws s3 cp --only-show-errors "s3://$LAKE_BUCKET/deployments/current.txt" - 2>/dev/null | tr -d '[:space:]')" || true
  [ -n "$v" ] || { echo "deployments/current.txt not found: nothing to deploy yet"; exit 3; }
fi
[[ "$v" =~ ^[A-Za-z0-9._-]{1,64}$ ]] || { echo "bad version '$v'"; exit 2; }
tmp=$(mktemp -d); trap 'rm -rf "$tmp"' EXIT
aws s3 cp --only-show-errors "s3://$LAKE_BUCKET/deployments/releases/$v/evsg-bundle.tgz" "$tmp/"
aws s3 cp --only-show-errors "s3://$LAKE_BUCKET/deployments/releases/$v/evsg-bundle.tgz.sha256" "$tmp/"
(cd "$tmp" && sha256sum -c evsg-bundle.tgz.sha256)
dest="/opt/evsg/releases/$v"
rm -rf "$dest.new" && mkdir -p "$dest.new" && tar --warning=no-unknown-keyword -xzf "$tmp/evsg-bundle.tgz" -C "$dest.new"  # macOS bundles carry xattr headers
rm -rf "$dest" && mv "$dest.new" "$dest"
ln -sfn "$dest" /opt/evsg/current
/opt/evsg/bin/evsg-stack.sh build
systemctl restart evsg-stack.service
/opt/evsg/bin/evsg-stack.sh ps
ls -1dt /opt/evsg/releases/*/ | tail -n +4 | xargs -r rm -rf
echo "[deploy] release $v active"
