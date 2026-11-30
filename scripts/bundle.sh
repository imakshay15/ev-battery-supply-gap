#!/usr/bin/env bash
# Build the application bundle that the EC2 host installs: committed files only (git archive), so
# untracked files such as .env or terraform.tfvars can never be shipped. Usage: scripts/bundle.sh <out.tgz>
set -euo pipefail
out="${1:-dist/evsg-bundle.tgz}"
cd "$(git rev-parse --show-toplevel)"
if [ -n "$(git status --porcelain)" ]; then
  echo "WARNING: uncommitted changes are NOT in the bundle (git archive uses HEAD)." >&2
fi
mkdir -p "$(dirname "$out")"
git archive --format=tar.gz -o "$out" HEAD -- src jobs config data docker scripts requirements*.txt pyproject.toml README.md
if command -v sha256sum >/dev/null; then SUM="sha256sum"; else SUM="shasum -a 256"; fi
(cd "$(dirname "$out")" && $SUM "$(basename "$out")" > "$(basename "$out").sha256")
echo "$out ($(du -h "$out" | cut -f1)), sha256 $(cut -d' ' -f1 "$out.sha256")"
