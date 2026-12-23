#!/usr/bin/env bash
# Guided AWS deployment from a Mac (zsh/bash Terminal). Run from the repository root:
#
#   scripts/mac_deploy.sh            # tools -> sign-in -> terraform plan -> [you type 'apply'] -> deploy -> smoke test
#   scripts/mac_deploy.sh plan       # stop after the plan (nothing is created)
#   scripts/mac_deploy.sh deploy     # after a successful apply: initial load, release, pipeline run, smoke test
#   scripts/mac_deploy.sh release    # ship code/host-script changes only
#   scripts/mac_deploy.sh smoke [--skip lambda pipeline glue athena budget host]   # checks only
#   UN_TRADE_BIG_DATA (after plan/apply and a release):
#   scripts/mac_deploy.sh untrade-upload       # ~/Downloads/bigdata/untrade_upload -> s3 bronze/untrade/, verified
#   scripts/mac_deploy.sh untrade-run [yes]    # Kafka stream + Spark on the host (yes = reuse the last stream)
#   scripts/mac_deploy.sh untrade-comtrade [YYYYMM|auto]   # run the Comtrade Lambda now
#   scripts/mac_deploy.sh untrade-comext [12]  # Eurostat Comext: latest N months (~400 MB each as CSV) -> S3 -> Spark
#   scripts/mac_deploy.sh untrade-verify       # Glue tables, Athena row counts, GB in S3, last run report
#   scripts/mac_deploy.sh destroy              # remove EVERYTHING from AWS incl. S3 data (shows the list, asks first)
#   scripts/mac_deploy.sh final                # after plan + apply: release, Comtrade, UN_TRADE, Comext, smoke, verify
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
shift || true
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
  if ! command -v sha256sum >/dev/null; then
    printf '#!/bin/sh\nexec shasum -a 256 "$@"\n' > "$TOOLS/bin/sha256sum"
    chmod +x "$TOOLS/bin/sha256sum"
  fi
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
  local sig; sig=$(pkgutil --check-signature "$tmp/AWSCLIV2.pkg" 2>&1 || true)
  printf '%s\n' "$sig"
  # Apple-verified Developer ID signature + notarization, and an Amazon entity in the certificate chain.
  case "$sig" in *"signed by a developer certificate issued by Apple"*) ;; *) fail "AWS CLI package: not Developer ID signed";; esac
  case "$sig" in *"trusted by the Apple notary service"*) ;; *) fail "AWS CLI package: not notarized";; esac
  case "$sig" in
    *"Amazon"*|*"AMZN"*) echo "Signature OK (Amazon, Apple-notarized)";;
    *) fail "AWS CLI package signer is not Amazon (see the certificate chain above); not installing it";;
  esac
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
  if command -v terraform >/dev/null; then echo "Terraform ok: $(terraform version | sed -n 1p)"; return; fi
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
  terraform version | sed -n 1p
}

# For long-running Python steps (load, smoke test): boto3 fetches fresh short-lived credentials on demand
# through credential_process -> `aws configure export-credentials`, so nothing expires mid-run. The config
# file written here holds only a command, never a secret.
py_aws() {
  local cfg="$PWD/.aws-evsg-process.config" awsbin
  awsbin=$(command -v aws)
  cat > "$cfg" <<EOF
[profile evsg]
region = $REGION
credential_process = /usr/bin/env AWS_CONFIG_FILE=${AWS_CONFIG_FILE:-$HOME/.aws/config} $awsbin configure export-credentials --profile $PROFILE --format process
EOF
  env -u AWS_ACCESS_KEY_ID -u AWS_SECRET_ACCESS_KEY -u AWS_SESSION_TOKEN \
    AWS_CONFIG_FILE="$cfg" AWS_PROFILE=evsg AWS_REGION="$REGION" AWS_DEFAULT_REGION="$REGION" PATH="$PATH" "$@"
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
  local re='^[^@[:space:]]+@[^@[:space:]]+[.][^@[:space:]]+$'
  while ! [[ "$email" =~ $re ]]; do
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
  py_aws python -c "import boto3; print('Python AWS access OK, account', boto3.client('sts').get_caller_identity()['Account'])" \
    || fail "Python could not get AWS credentials through 'aws configure export-credentials'"
  say "Initial load to S3 bronze (real VAHAN/TradeStat workbooks + clearly-labelled synthetic OEM tables)"
  py_aws scripts/initial_load.sh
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
  py_aws scripts/smoke_test.sh | tee "$LOGDIR/smoke-$STAMP.txt"
}

# ----------------------------------------------------------------------------- UN_TRADE_BIG_DATA
UNTRADE_DIR="${UNTRADE_UPLOAD_DIR:-$HOME/Downloads/bigdata/untrade_upload}"
tfout() { terraform -chdir=infra/terraform output -raw "$1" 2>/dev/null || fail "Terraform output '$1' missing: run the plan/apply stages first"; }

untrade_upload() {
  [ -f "$UNTRADE_DIR/_manifest.json" ] || fail "no staging folder at $UNTRADE_DIR (build it with: python3 src/evsg/untrade/prepare.py --zip <zip> --out $UNTRADE_DIR)"
  local bucket; bucket=$(tfout lake_bucket)
  say "Upload $UNTRADE_DIR to s3://$bucket/bronze/untrade/ (allow-listed data only; manifest last)"
  python3 - "$UNTRADE_DIR" <<'PY'
import json, sys, pathlib
d = pathlib.Path(sys.argv[1]); m = json.loads((d / "_manifest.json").read_text())
on_disk = sorted(str(p.relative_to(d)) for p in d.rglob("*") if p.is_file() and p.name != ".DS_Store")
listed = sorted([f["key"] for f in m["files"]] + ["_manifest.json"])
if on_disk != listed:
    sys.exit(f"STOPPED: the folder differs from its manifest: extra={sorted(set(on_disk)-set(listed))} missing={sorted(set(listed)-set(on_disk))}")
for f in m["files"]:
    if (d / f["key"]).stat().st_size != f["bytes"]:
        sys.exit(f"STOPPED: {f['key']} size differs from the manifest")
print(f"{len(m['files'])} files, {sum(f['bytes'] for f in m['files'])/1e6:.0f} MB (sizes match the manifest)")
for f in m["files"]:
    print(f"  {f['bytes']/1e6:8.1f} MB  {f['key']:55s} {f['origin']}")
PY
  aws s3 sync "$UNTRADE_DIR" "s3://$bucket/bronze/untrade/" --profile "$PROFILE" --region "$REGION" \
    --exclude "_manifest.json" --exclude "*.DS_Store" --only-show-errors
  aws s3 cp "$UNTRADE_DIR/_manifest.json" "s3://$bucket/bronze/untrade/_manifest.json" --profile "$PROFILE" --region "$REGION" --only-show-errors
  say "Verify the uploaded objects against the manifest"
  aws s3api list-objects-v2 --bucket "$bucket" --prefix bronze/untrade/ --profile "$PROFILE" --region "$REGION" \
      --query 'Contents[].[Key,Size]' --output json > "$LOGDIR/untrade-s3-$STAMP.json"
  python3 - "$UNTRADE_DIR" "$LOGDIR/untrade-s3-$STAMP.json" <<'PY'
import json, sys, pathlib
m = json.loads((pathlib.Path(sys.argv[1]) / "_manifest.json").read_text())
s3 = {k.removeprefix("bronze/untrade/"): n for k, n in json.load(open(sys.argv[2]))}
bad = [f["key"] for f in m["files"] if s3.get(f["key"]) != f["bytes"]]
if bad:
    sys.exit(f"STOPPED: in S3 missing or wrong size: {bad}")
print(f"OK: all {len(m['files'])} files are in S3 with the manifest sizes")
PY
}

host_running() {
  local inst state; inst=$(tfout ec2_instance_id)
  state=$(aws ec2 describe-instances --profile "$PROFILE" --region "$REGION" --instance-ids "$inst" --query 'Reservations[0].Instances[0].State.Name' --output text)
  if [ "$state" != "running" ]; then
    echo "The host $inst is '$state'. Starting it resumes the hourly instance charge (~US\$0.05/hour; it stops again at 23:00 IST)."
    read -r -p "Start it now? Type 'start' to continue: " ok
    [ "$ok" = "start" ] || fail "host not started"
    aws ec2 start-instances --profile "$PROFILE" --region "$REGION" --instance-ids "$inst" --output text >/dev/null
    aws ec2 wait instance-running --profile "$PROFILE" --region "$REGION" --instance-ids "$inst"
  fi
  for _ in $(seq 1 60); do
    s=$(aws ssm describe-instance-information --profile "$PROFILE" --region "$REGION" \
        --filters "Key=InstanceIds,Values=$inst" --query 'InstanceInformationList[0].PingStatus' --output text 2>/dev/null || true)
    [ "$s" = "Online" ] && return 0; sleep 10
  done
  fail "host $inst not Online in Systems Manager after 10 minutes"
}

untrade_run() {
  local skip="${1:-no}" doc inst log run_id cmd
  doc=$(tfout untrade_run_document); inst=$(tfout ec2_instance_id); log=$(tfout ssm_log_group)
  host_running
  run_id="untrade-$(date -u +%Y%m%dT%H%M%SZ)"
  say "UN_TRADE run $run_id on the host (Kafka stream + Spark; about 10-20 minutes)"
  cmd=$(aws ssm send-command --profile "$PROFILE" --region "$REGION" --document-name "$doc" --instance-ids "$inst" \
    --parameters "runId=$run_id,skipStream=$skip" --timeout-seconds 600 \
    --cloud-watch-output-config "CloudWatchOutputEnabled=true,CloudWatchLogGroupName=$log" \
    --query Command.CommandId --output text)
  echo "command $cmd (full output also in CloudWatch log group $log)"
  AWS_PROFILE="$PROFILE" scripts/ssm_wait.sh "$REGION" "$cmd" "$inst" 60
}

untrade_comtrade() {
  local fn period="${1:-}" bucket out key status err; fn=$(tfout untrade_comtrade_lambda); bucket=$(tfout lake_bucket)
  local payload='{}'; [ -n "$period" ] && payload="{\"period\": \"$period\"}"
  out="$LOGDIR/untrade-comtrade-$STAMP.json"
  say "Invoke $fn $payload (255 UN Comtrade API calls; a run longer than 15 minutes continues in a second invocation)"
  err=$(aws lambda invoke --profile "$PROFILE" --region "$REGION" --function-name "$fn" --cli-read-timeout 960 \
    --cli-binary-format raw-in-base64-out --payload "$payload" "$out" --query 'FunctionError' --output text)
  cat "$out"; echo
  [ "$err" = "None" ] || fail "the Comtrade Lambda failed ($err); see CloudWatch log group /aws/lambda/$fn"
  key=$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1])).get("manifest",""))' "$out")
  [ -n "$key" ] || fail "no manifest key in the Lambda answer"
  for _ in $(seq 1 120); do
    status=$(aws s3 cp "s3://$bucket/$key" - --profile "$PROFILE" --region "$REGION" 2>/dev/null \
      | python3 -c 'import json,sys; m=json.load(sys.stdin); print(m.get("status","complete"), "part", m.get("parts",1), "calls", m.get("total_api_calls"), "of", m.get("expected_api_calls"), "records", m.get("total_records"), "failed", m.get("failed_calls"))' || echo "unknown")
    echo "  $(date +%H:%M:%S) $status"
    case "$status" in complete*) return 0 ;; esac
    sleep 30
  done
  fail "the Comtrade run did not complete within 60 minutes; see CloudWatch log group /aws/lambda/$fn"
}

final_run() {   # final_run [skip-comtrade]
  host_running
  say "Final run 1/6: release (app image with the latest code, host scripts)"
  AWS_PROFILE="$PROFILE" scripts/deploy.sh
  if [ "${1:-}" = "skip-comtrade" ]; then
    say "Final run 2/6: UN Comtrade Lambda skipped (its last run is in S3)"
  else
    say "Final run 2/6: UN Comtrade Lambda"
    untrade_comtrade ""
  fi
  say "Final run 3/6: UN_TRADE tables (reuses the last Kafka stream; adds the Comtrade API table)"
  untrade_run yes
  say "Final run 4/6: Eurostat Comext (months already loaded are skipped)"
  untrade_comext 12
  say "Final run 5/6: EV smoke test"
  py_aws scripts/smoke_test.sh | tee "$LOGDIR/smoke-$STAMP.txt"
  say "Final run 6/6: verify the data lake"
  untrade_verify
  say "Final run finished. Dashboard: $(tfout dashboard_tunnel_command)  then open http://localhost:8501"
}

athena_print() {   # athena_print <workgroup> <sql>: run one query and print its rows
  local qid st
  qid=$(aws athena start-query-execution --profile "$PROFILE" --region "$REGION" --work-group "$1" \
        --query-string "$2" --query QueryExecutionId --output text)
  for _ in $(seq 1 90); do
    st=$(aws athena get-query-execution --profile "$PROFILE" --region "$REGION" --query-execution-id "$qid" --query QueryExecution.Status.State --output text)
    case "$st" in SUCCEEDED|FAILED|CANCELLED) break ;; esac; sleep 2
  done
  [ "$st" = "SUCCEEDED" ] || { aws athena get-query-execution --profile "$PROFILE" --region "$REGION" --query-execution-id "$qid" --query QueryExecution.Status --output yaml; fail "Athena query $st"; }
  aws athena get-query-results --profile "$PROFILE" --region "$REGION" --query-execution-id "$qid" --output json \
    | python3 -c 'import json,sys; rows=json.load(sys.stdin)["ResultSet"]["Rows"]; [print("  " + "  ".join("%-24s" % c.get("VarCharValue","") for c in r["Data"])) for r in rows]'
  aws athena get-query-execution --profile "$PROFILE" --region "$REGION" --query-execution-id "$qid" \
    --query 'QueryExecution.Statistics.DataScannedInBytes' --output text | awk '{printf "  (scanned %.1f MB)\n", $1/1e6}'
}

untrade_verify() {
  local db wg bucket; db=$(tfout untrade_glue_database); wg=$(tfout athena_workgroup); bucket=$(tfout lake_bucket)
  say "Glue tables in $db"
  aws glue get-tables --profile "$PROFILE" --region "$REGION" --database-name "$db" \
    --query 'TableList[].[Name,Parameters.evsg_data_origin,StorageDescriptor.Location]' --output table
  say "Athena: row count per table (workgroup $wg)"
  athena_print "$wg" "SELECT table_name, n FROM (SELECT 'comtrade_trade' AS table_name, count(*) AS n FROM $db.comtrade_trade UNION ALL SELECT 'procurement_shipments (SYNTHETIC)', count(*) FROM $db.procurement_shipments UNION ALL SELECT 'ev_registrations', count(*) FROM $db.ev_registrations UNION ALL SELECT 'tradestat', count(*) FROM $db.tradestat UNION ALL SELECT 'inventory_snapshot (SYNTHETIC)', count(*) FROM $db.inventory_snapshot UNION ALL SELECT 'demand_history (SYNTHETIC)', count(*) FROM $db.demand_history) ORDER BY 1"
  if aws glue get-table --profile "$PROFILE" --region "$REGION" --database-name "$db" --name comext_trade >/dev/null 2>&1; then
    say "Athena: Eurostat Comext rows per month"
    athena_print "$wg" "SELECT period, count(*) AS rows, round(sum(value_eur) / 1e9, 1) AS value_billion_eur FROM $db.comext_trade GROUP BY 1 ORDER BY 1"
  fi
  say "Data in s3://$bucket under UN_TRADE prefixes"
  for prefix in bronze/untrade/ silver/untrade/; do
    aws s3 ls "s3://$bucket/$prefix" --recursive --summarize --profile "$PROFILE" --region "$REGION" \
      | awk -v p="$prefix" '/Total Objects/{o=$3} /Total Size/{printf "  %-16s %6d objects  %8.2f GB\n", p, o, $3/1e9}'
  done
  say "Latest run report: s3://$bucket/metadata/untrade/latest.json"
  if aws s3 cp "s3://$bucket/metadata/untrade/latest.json" "$LOGDIR/untrade-latest-$STAMP.json" --profile "$PROFILE" --region "$REGION" --only-show-errors 2>/dev/null; then
  python3 - "$LOGDIR/untrade-latest-$STAMP.json" <<'PY'
import json, sys
r = json.load(open(sys.argv[1]))
print(json.dumps({k: r.get(k) for k in ("run_id", "status", "seconds", "checks", "catalog")}, indent=1))
for t, v in sorted(r.get("tables", {}).items()):
    print("  %-28s %12s rows  %s" % (t, format(v["rows"], ","), v["origin"]))
PY
  fi
}

untrade_comext() {
  local months="${1:-12}" doc inst log cmd
  [[ "$months" =~ ^([1-9]|[12][0-9]|3[0-6])$ ]] || fail "months must be 1-36"
  doc=$(tfout untrade_comext_document); inst=$(tfout ec2_instance_id); log=$(tfout ssm_log_group)
  host_running
  say "Eurostat Comext: the latest $months complete months -> S3 -> Spark (about 3-5 minutes per month)"
  cmd=$(aws ssm send-command --profile "$PROFILE" --region "$REGION" --document-name "$doc" --instance-ids "$inst" \
    --parameters "months=$months" --timeout-seconds 600 \
    --cloud-watch-output-config "CloudWatchOutputEnabled=true,CloudWatchLogGroupName=$log" \
    --query Command.CommandId --output text)
  echo "command $cmd (full output also in CloudWatch log group $log). If this window closes, the run continues on the host;"
  echo "start the same stage again later: months already loaded are skipped."
  AWS_PROFILE="$PROFILE" scripts/ssm_wait.sh "$REGION" "$cmd" "$inst" 240
}

destroy_all() {   # remove the whole project from AWS (asks first; deletes all S3 data)
  local tf=infra/terraform left bucket
  bucket=$(tfout lake_bucket)
  say "terraform init"
  with_creds terraform -chdir=$tf init -input=false
  say "What will be DELETED (terraform plan -destroy; read-only, nothing is deleted yet)"
  with_creds terraform -chdir=$tf plan -destroy -input=false -var force_destroy_bucket=true -out=destroy.tfplan
  terraform -chdir=$tf show -no-color destroy.tfplan > "$LOGDIR/destroy-plan-$STAMP.txt"
  terraform -chdir=$tf show -json destroy.tfplan | python3 -c '
import json, sys, collections
p = json.load(sys.stdin)
c = collections.Counter(r["type"] for r in p.get("resource_changes", []) if "delete" in r["change"]["actions"])
print(f"{sum(c.values())} resources will be deleted:")
for k, v in sorted(c.items()): print(f"  {v:3d}  {k}")
' | tee "$LOGDIR/destroy-summary-$STAMP.txt"
  rm -f $tf/destroy.tfplan
  echo
  echo "THIS CANNOT BE UNDONE. It deletes the EC2 server and its disk, the Lambdas, schedules, Glue databases and"
  echo "all their tables, the Athena workgroup and saved queries, logs, alarms, the budget, IAM roles, and the S3"
  echo "bucket $bucket with ALL data and all old versions (~7 GB). Billing for these stops."
  echo "Your code stays on this Mac and on GitHub; the project can be rebuilt with: scripts/mac_deploy.sh"
  echo "Full list: $LOGDIR/destroy-plan-$STAMP.txt"
  read -r -p "Type 'destroy' to permanently delete everything above: " ok
  [ "$ok" = "destroy" ] || fail "nothing was deleted"
  say "1/2: let Terraform empty the bucket (sets force_destroy on the bucket; no data changes yet)"
  with_creds terraform -chdir=$tf apply -input=false -auto-approve -target=aws_s3_bucket.lake -var force_destroy_bucket=true
  say "2/2: terraform destroy"
  with_creds terraform -chdir=$tf destroy -input=false -auto-approve -var force_destroy_bucket=true | tee "$LOGDIR/destroy-$STAMP.txt"
  say "Check that nothing of the project is left"
  left=$(with_creds sh -c "
    aws s3api list-buckets --query 'Buckets[?Name==\`$bucket\`].Name' --output text
    aws lambda list-functions --query 'Functions[?starts_with(FunctionName, \`ev-supply-gap\`)].FunctionName' --output text
    aws glue get-databases --query 'DatabaseList[?starts_with(Name, \`ev_supply_gap\`)].Name' --output text
    aws logs describe-log-groups --query 'logGroups[?contains(logGroupName, \`ev-supply-gap\`)].logGroupName' --output text
    aws ec2 describe-instances --filters Name=tag:Name,Values='ev-supply-gap*' Name=instance-state-name,Values=pending,running,stopping,stopped --query 'Reservations[].Instances[].InstanceId' --output text
  " | tr -s '[:space:]' ' ')
  if [ -z "${left// /}" ]; then echo "Nothing left: the project is removed from AWS."; else echo "Still present: $left"; fi
  echo "Resources in Terraform state now: $(terraform -chdir=$tf state list 2>/dev/null | wc -l | tr -d ' ')"
}

case "$STAGE" in
  all)    preflight; install_aws_cli; install_terraform; python_env; sign_in; tfvars; plan; apply; deploy ;;
  plan)   preflight; install_aws_cli; install_terraform; sign_in; tfvars; plan ;;
  apply)  preflight; sign_in; apply ;;
  deploy) preflight; python_env; sign_in; deploy ;;
  release) preflight; sign_in; AWS_PROFILE="$PROFILE" scripts/deploy.sh ;;          # new app release + host scripts only
  smoke)  preflight; python_env; sign_in; py_aws scripts/smoke_test.sh "$@" | tee "$LOGDIR/smoke-$STAMP.txt" ;;
  untrade-upload)   preflight; sign_in; untrade_upload ;;
  untrade-run)      preflight; sign_in; untrade_run "${1:-no}" ;;          # untrade-run yes = reuse the last stream
  untrade-comtrade) preflight; sign_in; untrade_comtrade "${1:-}" ;;       # optional YYYYMM or auto
  untrade-verify)   preflight; sign_in; untrade_verify ;;
  untrade-comext)   preflight; sign_in; untrade_comext "${1:-12}" ;;      # Eurostat Comext, latest N months (default 12)
  final)            preflight; python_env; sign_in; final_run "${1:-}" ;;
  destroy)          preflight; sign_in; destroy_all ;;                    # remove the project from AWS (asks first)   # final skip-comtrade = keep the last Comtrade run          # after plan + apply: everything, in order, with checks
  *) fail "unknown stage '$STAGE' (use: all | plan | apply | deploy | release | smoke [--skip ...] | untrade-upload | untrade-run [yes] | untrade-comtrade [YYYYMM|auto] | untrade-comext [months] | untrade-verify | final | destroy)" ;;
esac
say "Done. Log: $LOG"
