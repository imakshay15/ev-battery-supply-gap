# ---------------------------------------------------------------------------
# UN_TRADE_BIG_DATA on the same host and bucket (no new servers):
#   * Glue database <project>_untrade for the Silver tables the host registers (silver/untrade/<table>/)
#   * SSM document <project>-untrade-run: Kafka stream + Spark Bronze->Silver + catalog, on demand
#   * the project's UN Comtrade Lambda (USA, 15 electronics HS codes x 17 partners), monthly, writing to
#     bronze/untrade/comtrade_api/ only
#   * a few saved Athena queries
# Host permissions for this are in ec2.tf (statements named Untrade*).
# ---------------------------------------------------------------------------
resource "aws_glue_catalog_database" "untrade" {
  name        = replace("${local.name}_untrade", "-", "_")
  description = "UN_TRADE_BIG_DATA Silver tables (Parquet in s3://<bucket>/silver/untrade/). Tables marked evsg_data_origin=synthetic hold generated data, not real company data."
}

resource "aws_ssm_document" "untrade_run" {
  name            = "${local.name}-untrade-run"
  document_type   = "Command"
  document_format = "JSON"
  content = jsonencode({
    schemaVersion = "2.2"
    description   = "UN_TRADE run on the host: procurement CSV -> Kafka -> S3 bronze, Spark Bronze -> Silver, Glue tables"
    parameters = {
      runId = {
        type           = "String"
        description    = "Run id (letters, digits, . _ -)"
        allowedPattern = "^[A-Za-z0-9._-]{1,64}$"
      }
      skipStream = {
        type          = "String"
        description   = "yes = reuse the newest procurement stream already in S3 (no Kafka replay)"
        allowedValues = ["no", "yes"]
        default       = "no"
      }
    }
    mainSteps = [{
      action = "aws:runShellScript"
      name   = "untradeRun"
      inputs = {
        timeoutSeconds = "3600"
        runCommand     = ["/opt/evsg/bin/evsg-untrade-run.sh '{{ runId }}' '{{ skipStream }}'"]
      }
    }]
  })
}

resource "aws_ssm_document" "untrade_comext" {
  name            = "${local.name}-untrade-comext"
  document_type   = "Command"
  document_format = "JSON"
  content = jsonencode({
    schemaVersion = "2.2"
    description   = "UN_TRADE: Eurostat Comext monthly bulk files -> S3 bronze (7z + CSV) -> Spark -> silver/untrade/comext_trade/"
    parameters = {
      months = {
        type           = "String"
        description    = "How many of the latest complete months to load (1-36). Months already loaded are skipped."
        allowedPattern = "^([1-9]|[12][0-9]|3[0-6])$"
        default        = "12"
      }
    }
    mainSteps = [{
      action = "aws:runShellScript"
      name   = "untradeComext"
      inputs = {
        timeoutSeconds = "14400"
        runCommand     = ["/opt/evsg/bin/evsg-untrade-comext.sh '{{ months }}'"]
      }
    }]
  })
}

# ----------------------------------------------------------------------------- Comtrade Lambda
data "archive_file" "untrade_comtrade" {
  type        = "zip"
  output_path = "${path.module}/build/untrade_comtrade.zip"
  source_file = "${path.module}/../../lambdas/untrade_comtrade/lambda_ingest_un_trade.py"
}

resource "aws_iam_role" "untrade_lambda" {
  name               = "${local.name}-untrade-comtrade-role"
  assume_role_policy = data.aws_iam_policy_document.lambda_assume.json
}

data "aws_iam_policy_document" "untrade_lambda" {
  statement {
    sid       = "OwnLogs"
    actions   = ["logs:CreateLogStream", "logs:PutLogEvents"]
    resources = ["${aws_cloudwatch_log_group.untrade_lambda.arn}:*"]
  }

  statement {
    sid       = "WriteComtradeApiBronze"
    actions   = ["s3:PutObject"]
    resources = ["${local.bucket_arn}/bronze/untrade/comtrade_api/*"]
  }

  # A run that would pass Lambda's 15-minute limit continues in a new invocation of the same function.
  # The ARN is built from its name (referencing the function itself would make a dependency cycle).
  statement {
    sid       = "ContinueInNextInvocation"
    actions   = ["lambda:InvokeFunction"]
    resources = ["arn:${data.aws_partition.current.partition}:lambda:${var.aws_region}:${local.account_id}:function:${local.name}-untrade-comtrade"]
  }
}

resource "aws_iam_role_policy" "untrade_lambda" {
  name   = "untrade-comtrade-access"
  role   = aws_iam_role.untrade_lambda.id
  policy = data.aws_iam_policy_document.untrade_lambda.json
}

resource "aws_cloudwatch_log_group" "untrade_lambda" {
  #checkov:skip=CKV_AWS_158:AWS-managed encryption at rest; a customer KMS key adds cost and key management for low-sensitivity logs.
  #checkov:skip=CKV_AWS_338:Retention is configurable (var.log_retention_days, default 14) to keep storage cost low.
  name              = "/aws/lambda/${local.name}-untrade-comtrade"
  retention_in_days = var.log_retention_days
}

resource "aws_lambda_function" "untrade_comtrade" {
  #checkov:skip=CKV_AWS_117:No VPC: the function calls a public API and S3; a VPC would need a NAT gateway (about USD 30+/month).
  #checkov:skip=CKV_AWS_115:Reserved concurrency is not needed for a monthly function.
  #checkov:skip=CKV_AWS_116:No DLQ: async retries are off (a retry would repeat 255 API calls); failures show in the logs and the error alarm.
  #checkov:skip=CKV_AWS_272:Code signing is not used in this portfolio deployment; the zip is built by Terraform from reviewed repository code.
  #checkov:skip=CKV_AWS_173:Environment variables hold no secrets (bucket name, prefix, period, flow); AWS-managed encryption at rest applies.
  #checkov:skip=CKV_AWS_50:X-Ray is not needed for a monthly batch function.
  function_name    = "${local.name}-untrade-comtrade"
  description      = "UN_TRADE: UN Comtrade preview API (USA, electronics HS codes) into s3 bronze/untrade/comtrade_api/"
  role             = aws_iam_role.untrade_lambda.arn
  runtime          = var.lambda_runtime
  handler          = "lambda_ingest_un_trade.lambda_handler"
  filename         = data.archive_file.untrade_comtrade.output_path
  source_code_hash = data.archive_file.untrade_comtrade.output_base64sha256
  timeout          = 900 # 255 API calls with the API's 1.2 s spacing take about 6-10 minutes
  memory_size      = 256
  architectures    = ["arm64"]

  environment {
    variables = {
      BUCKET_NAME = aws_s3_bucket.lake.bucket
      KEY_PREFIX  = "bronze/untrade/comtrade_api/"
      PERIOD      = var.untrade_comtrade_period
      FLOW_CODE   = var.untrade_comtrade_flow
    }
  }

  logging_config {
    log_format = "Text"
    log_group  = aws_cloudwatch_log_group.untrade_lambda.name
  }

  depends_on = [aws_cloudwatch_log_group.untrade_lambda, aws_iam_role_policy.untrade_lambda]
}

resource "aws_lambda_function_event_invoke_config" "untrade_comtrade" {
  function_name                = aws_lambda_function.untrade_comtrade.function_name
  maximum_retry_attempts       = 0
  maximum_event_age_in_seconds = 3600
}

resource "aws_cloudwatch_metric_alarm" "untrade_lambda_errors" {
  alarm_name          = "${local.name}-untrade-comtrade-errors"
  alarm_description   = "The UN_TRADE Comtrade Lambda failed."
  namespace           = "AWS/Lambda"
  metric_name         = "Errors"
  dimensions          = { FunctionName = aws_lambda_function.untrade_comtrade.function_name }
  statistic           = "Sum"
  period              = 3600
  evaluation_periods  = 1
  threshold           = 0
  comparison_operator = "GreaterThanThreshold"
  treat_missing_data  = "notBreaching"
  alarm_actions       = [aws_sns_topic.alerts.arn]
}

# ----------------------------------------------------------------------------- monthly schedule
resource "aws_iam_role" "untrade_scheduler" {
  count              = var.untrade_comtrade_schedule == "" ? 0 : 1
  name               = "${local.name}-untrade-scheduler-role"
  assume_role_policy = data.aws_iam_policy_document.scheduler_assume.json
}

resource "aws_iam_role_policy" "untrade_scheduler" {
  count = var.untrade_comtrade_schedule == "" ? 0 : 1
  name  = "invoke-untrade-comtrade"
  role  = aws_iam_role.untrade_scheduler[0].id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Sid      = "InvokeUntradeComtrade"
      Effect   = "Allow"
      Action   = ["lambda:InvokeFunction"]
      Resource = [aws_lambda_function.untrade_comtrade.arn, "${aws_lambda_function.untrade_comtrade.arn}:*"]
    }]
  })
}

resource "aws_scheduler_schedule" "untrade_comtrade" {
  #checkov:skip=CKV_AWS_297:Schedule inputs hold no sensitive data; the AWS-owned key is used instead of a paid customer key.
  count                        = var.untrade_comtrade_schedule == "" ? 0 : 1
  name                         = "${local.name}-untrade-comtrade-monthly"
  group_name                   = aws_scheduler_schedule_group.main.name
  schedule_expression          = var.untrade_comtrade_schedule
  schedule_expression_timezone = var.schedule_timezone

  flexible_time_window {
    mode = "OFF"
  }

  target {
    arn      = aws_lambda_function.untrade_comtrade.arn
    role_arn = aws_iam_role.untrade_scheduler[0].arn
    input    = jsonencode({ period = "auto" }) # the month six months back
    retry_policy {
      maximum_retry_attempts = 0
    }
  }
}

# ----------------------------------------------------------------------------- saved Athena queries
locals {
  untrade_db = aws_glue_catalog_database.untrade.name
  untrade_queries = {
    "untrade-01-table-row-counts" = <<-SQL
      SELECT 'comtrade_trade' AS table_name, count(*) AS row_count FROM ${local.untrade_db}.comtrade_trade
      UNION ALL SELECT 'procurement_shipments (SYNTHETIC)', count(*) FROM ${local.untrade_db}.procurement_shipments
      UNION ALL SELECT 'ev_registrations', count(*) FROM ${local.untrade_db}.ev_registrations
      UNION ALL SELECT 'tradestat', count(*) FROM ${local.untrade_db}.tradestat
      UNION ALL SELECT 'inventory_snapshot (SYNTHETIC)', count(*) FROM ${local.untrade_db}.inventory_snapshot
      UNION ALL SELECT 'shipment_events (SYNTHETIC)', count(*) FROM ${local.untrade_db}.shipment_events
    SQL
    "untrade-02-comtrade-top-partners" = <<-SQL
      -- UN Comtrade bulk data (public): largest partner flows by primary value, excluding the World aggregate
      SELECT reporter_desc, flow_desc, partner_desc, cmd_code, round(sum(primary_value) / 1e6, 2) AS value_musd
      FROM ${local.untrade_db}.comtrade_trade
      WHERE partner_code <> 0
      GROUP BY 1, 2, 3, 4
      ORDER BY value_musd DESC
      LIMIT 20
    SQL
    "untrade-03-ev-registrations-by-maker" = <<-SQL
      -- VAHAN EV registrations (public), all RTOs summed
      SELECT year, maker, sum(registrations) AS registrations
      FROM ${local.untrade_db}.ev_registrations
      GROUP BY 1, 2
      ORDER BY year DESC, registrations DESC
      LIMIT 30
    SQL
    "untrade-04-procurement-by-origin-SYNTHETIC" = <<-SQL
      -- SYNTHETIC procurement benchmark (streamed through Kafka): not real company data
      SELECT origin_country, transport_mode, count(*) AS shipments, round(avg(transit_days), 1) AS avg_transit_days,
             round(sum(invoice_value_usd) / 1e6, 2) AS invoice_musd
      FROM ${local.untrade_db}.procurement_shipments
      GROUP BY 1, 2
      ORDER BY invoice_musd DESC
      LIMIT 20
    SQL
    "untrade-06-comext-eu-battery-imports" = <<-SQL
      -- Eurostat Comext (public): EU member-state imports of lithium-ion batteries (CN 8507 60) by partner, per month
      SELECT period, partner, round(sum(value_eur) / 1e6, 1) AS value_meur, round(sum(quantity_kg) / 1e6, 1) AS kilotonnes
      FROM ${local.untrade_db}.comext_trade
      WHERE product_hs6 = '850760' AND flow = '1'
      GROUP BY 1, 2
      ORDER BY period DESC, value_meur DESC
      LIMIT 50
    SQL
    "untrade-07-comext-rows-per-month" = <<-SQL
      SELECT period, count(*) AS rows, round(sum(value_eur) / 1e9, 1) AS value_beur
      FROM ${local.untrade_db}.comext_trade
      GROUP BY 1
      ORDER BY 1
    SQL
    "untrade-05-inventory-stockouts-SYNTHETIC" = <<-SQL
      -- SYNTHETIC OEM inventory snapshot: stockout rows per plant and product
      SELECT plant_id, product_id, count_if(stockout_flag) AS stockout_days, count(*) AS snapshot_days
      FROM ${local.untrade_db}.inventory_snapshot
      GROUP BY 1, 2
      ORDER BY stockout_days DESC
      LIMIT 20
    SQL
  }
}

resource "aws_athena_named_query" "untrade" {
  for_each  = local.untrade_queries
  name      = each.key
  workgroup = aws_athena_workgroup.main.name
  database  = local.untrade_db
  query     = each.value
}
