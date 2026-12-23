#!/usr/bin/env bash
# Release the current commit to the EC2 host: bundle -> s3://<bucket>/deployments/releases/<version>/ ->
# SSM deploy document -> wait and print the result. Needs: AWS CLI v2 signed in (aws sso login), Terraform outputs.
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"
tf() { terraform -chdir=infra/terraform output -raw "$1"; }
BUCKET=$(tf lake_bucket); INSTANCE=$(tf ec2_instance_id); REGION=$(tf region); DOC=$(tf deploy_document); LOG=$(tf ssm_log_group)
VERSION="${1:-$(git rev-parse --short HEAD)-$(date -u +%Y%m%dT%H%M%SZ)}"
scripts/bundle.sh "dist/evsg-bundle.tgz"
# Host scripts travel with the release: the deploy document copies deployments/host/ before it runs them.
# Same objects and content type as Terraform's aws_s3_object.host_scripts, so Terraform sees no drift.
for f in scripts/ec2/*.sh; do
  aws s3 cp --only-show-errors --region "$REGION" --content-type text/x-shellscript "$f" "s3://$BUCKET/deployments/host/$(basename "$f")"
done
aws s3 cp --only-show-errors --region "$REGION" dist/evsg-bundle.tgz "s3://$BUCKET/deployments/releases/$VERSION/evsg-bundle.tgz"
aws s3 cp --only-show-errors --region "$REGION" dist/evsg-bundle.tgz.sha256 "s3://$BUCKET/deployments/releases/$VERSION/evsg-bundle.tgz.sha256"
echo "$VERSION" | aws s3 cp --only-show-errors --region "$REGION" - "s3://$BUCKET/deployments/current.txt"
state=$(aws ec2 describe-instances --region "$REGION" --instance-ids "$INSTANCE" --query 'Reservations[0].Instances[0].State.Name' --output text)
if [ "$state" != "running" ]; then
  echo "Release $VERSION uploaded. The host is '$state'; it installs the current release when it boots:"
  echo "  aws ec2 start-instances --region $REGION --instance-ids $INSTANCE"
  exit 0
fi
CMD=$(aws ssm send-command --region "$REGION" --document-name "$DOC" --instance-ids "$INSTANCE" \
  --parameters "version=$VERSION" --timeout-seconds 600 \
  --cloud-watch-output-config "CloudWatchOutputEnabled=true,CloudWatchLogGroupName=$LOG" \
  --query Command.CommandId --output text)
echo "deploy command $CMD sent; waiting (image build can take 5-10 minutes on first deploy)"
scripts/ssm_wait.sh "$REGION" "$CMD" "$INSTANCE"
