# ---------------------------------------------------------------------------
# Lambda: scheduled batch ingest of public APIs into S3 Bronze (no Spark, no ML here).
# Code = src/evsg/sources (standard library + boto3 from the runtime), packaged from the repository.
# ---------------------------------------------------------------------------
data "archive_file" "ingest" {
  type        = "zip"
  output_path = "${path.module}/build/ingest.zip"

  source {
    content  = file("${path.module}/../../src/evsg/__init__.py")
    filename = "evsg/__init__.py"
  }

  dynamic "source" {
    for_each = fileset("${path.module}/../../src/evsg/sources", "*.py")
    content {
      content  = file("${path.module}/../../src/evsg/sources/${source.value}")
      filename = "evsg/sources/${source.value}"
    }
  }
}

data "aws_iam_policy_document" "lambda_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["lambda.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "lambda" {
  name               = "${local.name}-lambda-role"
  assume_role_policy = data.aws_iam_policy_document.lambda_assume.json
}

data "aws_iam_policy_document" "lambda_access" {
  statement {
    sid       = "OwnLogs"
    actions   = ["logs:CreateLogStream", "logs:PutLogEvents"]
    resources = ["${aws_cloudwatch_log_group.ingest.arn}:*"]
  }

  statement {
    sid     = "WriteBronzeApiSources"
    actions = ["s3:PutObject"]
    resources = [
      "${local.bucket_arn}/bronze/open_meteo/*", "${local.bucket_arn}/bronze/gdelt_doc/*", "${local.bucket_arn}/bronze/comtrade/*",
      "${local.bucket_arn}/metadata/manifests/*",
    ]
  }

  # HeadObject on the run manifest decides whether a source already completed. Without ListBucket,
  # S3 answers 403 instead of 404 for a missing key, so a narrow ListBucket is required.
  statement {
    sid       = "CheckManifests"
    actions   = ["s3:GetObject"]
    resources = ["${local.bucket_arn}/metadata/manifests/*"]
  }

  statement {
    sid       = "ListManifests"
    actions   = ["s3:ListBucket"]
    resources = [local.bucket_arn]
    condition {
      test     = "StringLike"
      variable = "s3:prefix"
      values   = ["metadata/manifests/*"]
    }
  }

  statement {
    sid       = "DeadLetterQueue"
    actions   = ["sqs:SendMessage"]
    resources = [aws_sqs_queue.ingest_dlq.arn]
  }

  statement {
    sid       = "ReadOptionalComtradeKey"
    actions   = ["ssm:GetParameter"]
    resources = ["arn:${data.aws_partition.current.partition}:ssm:${var.aws_region}:${local.account_id}:parameter/${local.name}/comtrade_key"]
  }

  statement {
    sid     = "TriggerPipelineOnHost"
    actions = ["ssm:SendCommand"]
    resources = [
      aws_ssm_document.run_pipeline.arn,
      "arn:${data.aws_partition.current.partition}:ec2:${var.aws_region}:${local.account_id}:instance/${aws_instance.pipeline.id}",
    ]
  }
}

resource "aws_iam_role_policy" "lambda_access" {
  name   = "ingest-access"
  role   = aws_iam_role.lambda.id
  policy = data.aws_iam_policy_document.lambda_access.json
}

resource "aws_cloudwatch_log_group" "ingest" {
  #checkov:skip=CKV_AWS_158:AWS-managed encryption at rest is used; a customer KMS key costs about USD 1/month and adds key management.
  #checkov:skip=CKV_AWS_338:Retention is configurable (var.log_retention_days, default 14) to keep storage cost low.
  name              = "/aws/lambda/${local.name}-ingest"
  retention_in_days = var.log_retention_days
}

# Failed async invocations (after the retry) are kept for 14 days for inspection. SQS-managed encryption.
resource "aws_sqs_queue" "ingest_dlq" {
  name                      = "${local.name}-ingest-dlq"
  message_retention_seconds = 1209600
  sqs_managed_sse_enabled   = true
}

resource "aws_lambda_function" "ingest" {
  #checkov:skip=CKV_AWS_117:No VPC: the function calls public APIs and S3; a VPC would need a NAT gateway (about USD 30+/month).
  #checkov:skip=CKV_AWS_115:Reserved concurrency is optional (var.lambda_reserved_concurrency); new accounts cannot reserve below the 10-execution minimum.
  #checkov:skip=CKV_AWS_272:Code signing is not used in this portfolio deployment; the zip is built by Terraform from reviewed repository code.
  #checkov:skip=CKV_AWS_173:Environment variables hold no secrets (bucket and resource names); AWS-managed encryption at rest applies.
  #checkov:skip=CKV_AWS_50:X-Ray is not needed for a once-a-day batch function; structured logs and the error alarm cover it.
  function_name    = "${local.name}-ingest"
  description      = "Daily batch ingest of public APIs (Open-Meteo, GDELT, UN Comtrade) into S3 Bronze"
  role             = aws_iam_role.lambda.arn
  runtime          = var.lambda_runtime
  handler          = "evsg.sources.lambda_handler.lambda_handler"
  filename         = data.archive_file.ingest.output_path
  source_code_hash = data.archive_file.ingest.output_base64sha256
  timeout          = 300
  memory_size      = 256
  architectures    = ["arm64"] # pure Python; Graviton is cheaper per GB-second

  reserved_concurrent_executions = var.lambda_reserved_concurrency

  dead_letter_config {
    target_arn = aws_sqs_queue.ingest_dlq.arn
  }

  environment {
    variables = {
      LAKE_BUCKET          = aws_s3_bucket.lake.bucket
      DEFAULT_SOURCES      = join(",", var.ingest_sources)
      COMTRADE_KEY_PARAM   = "/${local.name}/comtrade_key"
      PIPELINE_TRIGGER     = var.pipeline_trigger
      PIPELINE_INSTANCE_ID = aws_instance.pipeline.id
      PIPELINE_DOCUMENT    = aws_ssm_document.run_pipeline.name
      SSM_LOG_GROUP        = aws_cloudwatch_log_group.ssm.name
    }
  }

  logging_config {
    log_format = "Text"
    log_group  = aws_cloudwatch_log_group.ingest.name
  }

  depends_on = [aws_cloudwatch_log_group.ingest, aws_iam_role_policy.lambda_access]
}

# Async invocations from the scheduler: retry once; a retry skips sources that already completed.
resource "aws_lambda_function_event_invoke_config" "ingest" {
  function_name                = aws_lambda_function.ingest.function_name
  maximum_retry_attempts       = 1
  maximum_event_age_in_seconds = 3600
}
