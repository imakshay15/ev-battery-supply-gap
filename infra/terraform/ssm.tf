# ---------------------------------------------------------------------------
# SSM Run Command documents: the only remote actions on the host. Parameters are pattern-checked
# by SSM before the script runs, so they cannot inject shell commands.
# ---------------------------------------------------------------------------
resource "aws_ssm_document" "run_pipeline" {
  name            = "${local.name}-run-pipeline"
  document_type   = "Command"
  document_format = "JSON"
  content = jsonencode({
    schemaVersion = "2.2"
    description   = "Run the EV supply-gap pipeline on the host: S3 Bronze -> Spark -> S3 Silver/Gold -> Glue crawler"
    parameters = {
      runId = {
        type           = "String"
        description    = "Run id (from the ingest Lambda or chosen by hand)"
        allowedPattern = "^[A-Za-z0-9._-]{1,64}$"
      }
    }
    mainSteps = [{
      action = "aws:runShellScript"
      name   = "runPipeline"
      inputs = {
        timeoutSeconds = "3000"
        runCommand     = ["/opt/evsg/bin/evsg-run-pipeline.sh '{{ runId }}'"]
      }
    }]
  })
}

resource "aws_ssm_document" "deploy" {
  name            = "${local.name}-deploy"
  document_type   = "Command"
  document_format = "JSON"
  content = jsonencode({
    schemaVersion = "2.2"
    description   = "Install a released application bundle from s3://<bucket>/deployments/releases/<version>/ and restart the stack"
    parameters = {
      version = {
        type           = "String"
        description    = "Release version, or 'current' for the version named in deployments/current.txt"
        allowedPattern = "^[A-Za-z0-9._-]{1,64}$"
      }
    }
    mainSteps = [{
      action = "aws:runShellScript"
      name   = "deploy"
      inputs = {
        timeoutSeconds = "1800"
        runCommand = [
          "aws s3 cp --only-show-errors s3://${aws_s3_bucket.lake.bucket}/deployments/host/ /opt/evsg/bin/ --recursive",
          "chmod 0755 /opt/evsg/bin/*.sh",
          "/opt/evsg/bin/evsg-host-setup.sh",
          "/opt/evsg/bin/evsg-deploy.sh '{{ version }}'",
        ]
      }
    }]
  })
}

resource "aws_cloudwatch_log_group" "ssm" {
  #checkov:skip=CKV_AWS_158:AWS-managed encryption at rest; a customer KMS key adds cost and key management for low-sensitivity logs.
  #checkov:skip=CKV_AWS_338:Retention is configurable (var.log_retention_days, default 14) to keep storage cost low.
  name              = "/${local.name}/ssm-commands"
  retention_in_days = var.log_retention_days
}

resource "aws_cloudwatch_log_group" "app" {
  #checkov:skip=CKV_AWS_158:AWS-managed encryption at rest; a customer KMS key adds cost and key management for low-sensitivity logs.
  #checkov:skip=CKV_AWS_338:Retention is configurable (var.log_retention_days, default 14) to keep storage cost low.
  name              = "/${local.name}/containers"
  retention_in_days = var.log_retention_days
}
