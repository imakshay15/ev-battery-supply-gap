#!/usr/bin/env bash
# Guided AWS deployment from a Mac (zsh/bash Terminal). Run from the repository root:
#
#   scripts/mac_deploy.sh            # tools -> sign-in -> terraform plan -> [you type 'apply'] -> deploy -> smoke test
#   scripts/mac_deploy.sh plan       # stop after the plan (nothing is created)
#   scripts/mac_deploy.sh deploy     # after a successful apply: initial load, release, pipeline run, smoke test
#
# Safety: no access keys are ever written to disk. Sign-in uses `aws login` (browser). Short-lived session
# credentials are exported only into the environment of the terraform/python child processes. Nothing paid is
# created until you read the plan and type the word 'apply'. Every step is logged to deploy-logs/.
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"

PROFILE="${AWS_PROFILE_NAME:-default}"
REGION="ap-south-1"
TOOLS="$HOME/.evsg-tools"
LOGDIR="deploy-logs"
STAGE="${1:-all}"
mkdir -p "$LOGDIR" "$TOOLS/bin"
export PATH="$TOOLS/bin:$HOME/aws-cli:$PATH"
STAMP=$(date -u +%Y%m%dT%H%M%SZ)
LOG="$LOGDIR/$STAMP-$STAGE.log"
exec > >(tee -a "$LOG") 2>&1

say()  { printf '\n\033[1;34m==> %s\033[0m\n' "$*"; }
fail() { printf '\n\033[1;31mSTOPPED: %s\033[0m\n' "$*"; exit 1; }

# Run a command with fresh short-lived credentials from the signed-in profile (memory only, never written).
with_creds() {
  local envs
  envs=$(aws configure export-credentials --profile "$PROFILE" --format env-no-export) \
    || fail "could not read session credentials; run: aws login --profile $PROFILE --region $REGION"
  env -u AWS_PROFILE $envs AWS_REGION="$REGION" AWS_DEFAULT_REGION="$REGION" "$@"
}

preflight() {
  say "Preflight"
  [ "$(uname -s)" = "Darwin" ] || fail "this script is for macOS"
  command -v git >/dev/null && command -v python3 >/dev/null \
    || fail "git/python3 missing. Run: xcode-select --install   then re-run this script"
  python3 -c 'import sys; assert sys.version_info >= (3, 9)' || fail "python3 >= 3.9 needed"
  command -v sha256sum >/dev/null || cat > "$TOOLS/bin/sha256sum" <<'EOF'
#!/bin/sh
exec shasum -a 256 "$@"
EOF
  chmod +x "$TOOLS/bin/sha256sum"
  echo "macOS $(sw_vers -productVersion) $(uname -m), git $(git --version | cut -d' ' -f3), $(python3 --version)"
}

install_aws_cli() {
  if command -v aws >/dev/null; then
    local v; v=$(aws --version 2>&1 | sed -E 's#aws-cli/([0-9]+)\.([0-9]+)\..*#\1 \2#')
    set -- $v
    if [ "$1" -gt 2 ] || { [ "$1" -eq 2 ] && [ "$2" -ge 32 ]; }; then echo "AWS CLI ok: $(aws --version)"; return; fi
    echo "AWS CLI too old for 'aws login' ($(aws --version)); installing a current one for this user"
  fi
  say "Installing AWS CLI v2 for your user only (official Amazon package, no sudo)"
  local tmp; tmp=$(mktemp -d)
  curl -fsSL -o "$tmp/AWSCLIV2.pkg" https://awscli.amazonaws.com/AWSCLIV2.pkg
  pkgutil --check-signature "$tmp/AWSCLIV2.pkg" | grep -q "Amazon" || fail "AWS CLI package signature check failed"
  cat > "$tmp/choices.xml" <<EOF
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0"><array><dict>
  <key>choiceAttribute</key><string>customLocation</string>
  <key>attributeSetting</key><string>$HOME</string>
  <key>choiceIdentifier</key><string>default</string>
</dict></array></plist>
EOF
  installer -pkg "$tmp/AWSCLIV2.pkg" -target CurrentUserHomeDirectory -applyChoiceChangesXML "$tmp/choices.xml"
  ln -sf "$HOME/aws-cli/aws" "$TOOLS/bin/aws"
  ln -sf "$HOME/aws-cli/aws_completer" "$TOOLS/bin/aws_completer"
  rm -rf "$tmp"
  aws --version
}

install_terraform() {
  if command -v terraform >/dev/null; then echo "Terraform ok: $(terraform version | head -1)"; return; fi
  say "Installing Terraform (official HashiCorp release, checksum verified, into $TOOLS/bin)"
  local ver arch tmp
  ver=$(curl -fsSL https://checkpoint-api.hashicorp.com/v1/check/terraform | python3 -c 'import json,sys; print(json.load(sys.stdin)["current_version"])')
  arch=$([ "$(uname -m)" = "arm64" ] && echo arm64 || echo amd64)
  tmp=$(mktemp -d)
  curl -fsSL -o "$tmp/tf.zip" "https://releases.hashicorp.com/terraform/${ver}/terraform_${ver}_darwin_${arch}.zip"
  curl -fsSL -o "$tmp/SUMS" "https://releases.hashicorp.com/terraform/${ver}/terraform_${ver}_SHA256SUMS"
  want=$(grep "terraform_${ver}_darwin_${arch}.zip" "$tmp/SUMS" | cut -d' ' -f1)
  got=$(shasum -a 256 "$tmp/tf.zip" | cut -d' ' -f1)
  [ -n "$want" ] && [ "$want" = "$got" ] || fail "Terraform checksum mismatch"
  unzip -o -q "$tmp/tf.zip" terraform -d "$TOOLS/bin"
  rm -rf "$tmp"
  terraform version | head -1
}

python_env() {
  if [ ! -x .venv/bin/python ]; then
    say "Creating .venv for the load and smoke-test scripts (boto3 only)"
    python3 -m venv .venv
  fi
  .venv/bin/python -m pip install -q --upgrade pip
  .venv/bin/python -m pip install -q "boto3>=1.35"
  export PATH="$PWD/.venv/bin:$PATH"   # scripts call `python`
}

sign_in() {
  say "AWS sign-in (profile '$PROFILE', region $REGION)"
  if ! aws sts get-caller-identity --profile "$PROFILE" >/dev/null 2>&1; then
    echo "A browser window will open. Sign in to your AWS account there and approve the CLI access."
    aws login --profile "$PROFILE" --region "$REGION"
  fi
  aws configure set region "$REGION" --profile "$PROFILE"
  echo "Signed in as (no secrets shown):"
  aws sts get-caller-identity --profile "$PROFILE" --query '{Account:Account,Arn:Arn}' --output table
  echo "Session note: 'aws login' credentials refresh automatically for up to 12 hours; re-run 'aws login' after that."
}

tfvars() {
  local f=infra/terraform/terraform.tfvars
  if [ -f "$f" ]; then echo "Using existing $f"; return; fi
  say "Terraform settings"
  local email=""
  while ! printf '%s' "$email" | grep -Eq '^[^@[:space:]]+@[^@[:space:]]+\.[^@[:space:]]+$'; do
    read -r -p "E-mail for budget/alarm notifications (AWS sends one confirmation e-mail): " email
  done
  cat > "$f" <<EOF
# Created by scripts/mac_deploy.sh (git-ignored). No credentials here: Terraform gets short-lived
# session credentials from 'aws login' through the environment.
aws_region         = "$REGION"
budget_email       = "$email"
monthly_budget_usd = 25
auto_stop_schedule = "cron(0 23 * * ? *)"   # host stops every night (time zone set in scheduler.tf)
EOF
  echo "Wrote $f"
}

plan() {
  say "terraform init"
  with_creds terraform -chdir=infra/terraform init -input=false -upgrade
  say "terraform plan (read-only; creates nothing)"
  with_creds terraform -chdir=infra/terraform plan -input=false -out=tfplan
  terraform -chdir=infra/terraform show -no-color tfplan > "$LOGDIR/plan-$STAMP.txt"
  terraform -chdir=infra/terraform show -json tfplan | python3 -c '
import json, sys, collections
p = json.load(sys.stdin); c = collections.Counter()
for r in p.get("resource_changes", []):
    a = r["change"]["actions"]
    if a != ["no-op"]: c["+".join(a)] += 1; c["type:" + r["type"]] += 1 if "create" in a else 0
print("Plan actions:", {k: v for k, v in c.items() if not k.startswith("type:")})
print("Resources to create by type:")
for k, v in sorted(c.items()):
    if k.startswith("type:") and v: print(f"  {v:3d}  {k[5:]}")
' | tee "$LOGDIR/plan-summary-$STAMP.txt"
  cat <<'EOF'

ESTIMATED COST (ap-south-1, on-demand, before tax; see docs/DEPLOYMENT.md "Cost"; not a quote, and free-tier
eligibility is NOT assumed):
  * EC2 t3a.large host  ~US$0.05/hour while running (+ US$0.005/hour public IPv4)
  * EBS 30 GB gp3       ~US$2.7/month even while the host is stopped
  * With the nightly auto-stop and ~8 h/day use: roughly US$14/month; running 24x7: roughly US$43/month
  * Lambda, Scheduler, S3, Glue crawler, Athena, SNS, CloudWatch: under ~US$2/month at this data volume
  * The US$25 budget sends e-mails; it does NOT cap spending. Stop the host when idle:
      aws ec2 stop-instances --region ap-south-1 --instance-ids <id from terraform output>
  * Remove everything later with: terraform -chdir=infra/terraform destroy
EOF
  echo "Full plan saved to $LOGDIR/plan-$STAMP.txt"
}

apply() {
  [ -f infra/terraform/tfplan ] || fail "no saved plan; run: scripts/mac_deploy.sh plan"
  echo
  read -r -p "Create these AWS resources (this starts billing)? Type 'apply' to continue, anything else to stop: " ok
  [ "$ok" = "apply" ] || fail "not applied (you can re-run 'scripts/mac_deploy.sh' at any time)"
  say "terraform apply (the saved plan only)"
  with_creds terraform -chdir=infra/terraform apply -input=false tfplan
  rm -f infra/terraform/tfplan
  terraform -chdir=infra/terraform output | tee "$LOGDIR/outputs-$STAMP.txt"
  echo
  echo "ACTION: open the 'AWS Notification - Subscription Confirmation' e-mail and click Confirm subscription."
}

deploy() {
  terraform -chdir=infra/terraform output -raw lake_bucket >/dev/null 2>&1 || fail "no Terraform outputs; apply first"
  say "Initial load to S3 bronze (real VAHAN/TradeStat workbooks + clearly-labelled synthetic OEM tables)"
  with_creds env PATH="$PATH" scripts/initial_load.sh
  say "Release the application to the EC2 host (first build takes 5-10 minutes)"
  local inst; inst=$(terraform -chdir=infra/terraform output -raw ec2_instance_id)
  echo "Waiting for the host to report to Systems Manager..."
  for _ in $(seq 1 60); do
    s=$(aws ssm describe-instance-information --profile "$PROFILE" --region "$REGION" \
        --filters "Key=InstanceIds,Values=$inst" --query 'InstanceInformationList[0].PingStatus' --output text 2>/dev/null || true)
    [ "$s" = "Online" ] && break; sleep 10
  done
  [ "$s" = "Online" ] || fail "host $inst not Online in SSM after 10 minutes (check EC2 console > instance > status checks)"
  AWS_PROFILE="$PROFILE" scripts/deploy.sh
  say "Run the pipeline once now (ingest -> silver -> gold -> crawler)"
  AWS_PROFILE="$PROFILE" scripts/run_pipeline.sh
  say "Smoke test"
  with_creds env PATH="$PATH" scripts/smoke_test.sh | tee "$LOGDIR/smoke-$STAMP.txt"
}

case "$STAGE" in
  all)    preflight; install_aws_cli; install_terraform; python_env; sign_in; tfvars; plan; apply; deploy ;;
  plan)   preflight; install_aws_cli; install_terraform; sign_in; tfvars; plan ;;
  apply)  preflight; sign_in; apply ;;
  deploy) preflight; python_env; sign_in; deploy ;;
  *) fail "unknown stage '$STAGE' (use: all | plan | apply | deploy)" ;;
esac
say "Done. Log: $LOG"
