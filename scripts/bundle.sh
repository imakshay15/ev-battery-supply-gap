#!/usr/bin/env bash
# Build the application bundle that the EC2 host installs: git-tracked files plus NEW files that git does
# not ignore, under the application folders only (src jobs config data docker scripts ...). Ignored files
# such as .env, terraform.tfvars, deploy logs or Terraform state can never be shipped.
# Usage: scripts/bundle.sh <out.tgz>
set -euo pipefail
out="${1:-dist/evsg-bundle.tgz}"
cd "$(git rev-parse --show-toplevel)"
if [ -n "$(git status --porcelain --untracked-files=no)" ]; then
  echo "NOTE: uncommitted edits to tracked files are included in the bundle:" >&2
  git status --short --untracked-files=no >&2
fi
mkdir -p "$(dirname "$out")"
paths=(src jobs config data docker scripts 'requirements*.txt' pyproject.toml README.md)
new_files=$(git ls-files --others --exclude-standard -- "${paths[@]}" | grep -v '\.DS_Store$' || true)
if [ -n "$new_files" ]; then
  echo "NOTE: new (not yet committed) files are included in the bundle:" >&2
  printf '  %s\n' $new_files >&2
fi
{ git ls-files -z -- "${paths[@]}"; git ls-files -z --others --exclude-standard -- "${paths[@]}" | tr '\0' '\n' \
    | grep -v '\.DS_Store$' | tr '\n' '\0'; } \
  | COPYFILE_DISABLE=1 tar --null -T - -czf "$out"   # COPYFILE_DISABLE: no macOS ._ metadata entries
if command -v sha256sum >/dev/null; then SUM="sha256sum"; else SUM="shasum -a 256"; fi
(cd "$(dirname "$out")" && $SUM "$(basename "$out")" > "$(basename "$out").sha256")
echo "$out ($(du -h "$out" | cut -f1)), sha256 $(cut -d' ' -f1 "$out.sha256")"
