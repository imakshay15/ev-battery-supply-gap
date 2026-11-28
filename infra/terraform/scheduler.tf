# ---------------------------------------------------------------------------
# EventBridge Scheduler: daily ingest, monthly Comtrade, nightly EC2 stop (all in the configured time zone).
# ---------------------------------------------------------------------------
data "aws_iam_policy_document" "scheduler_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["scheduler.amazonaws.com"]
    }
    condition {
      test     = "StringEquals"
      variable = "aws:SourceAccount"
      values   = [local.account_id]
    }
  }
}

resource "aws_iam_role" "scheduler" {
  name               = "${local.name}-scheduler-role"
  assume_role_policy = data.aws_iam_policy_document.scheduler_assume.json
}

data "aws_iam_policy_document" "scheduler_access" {
  statement {
    sid       = "InvokeIngest"
    actions   = ["lambda:InvokeFunction"]
    resources = [aws_lambda_function.ingest.arn, "${aws_lambda_function.ingest.arn}:*"]
  }

  statement {
    sid       = "StopHostAtNight"
    actions   = ["ec2:StopInstances"]
    resources = ["arn:${data.aws_partition.current.partition}:ec2:${var.aws_region}:${local.account_id}:instance/${aws_instance.pipeline.id}"]
  }
}

resource "aws_iam_role_policy" "scheduler_access" {
  name   = "scheduler-targets"
  role   = aws_iam_role.scheduler.id
  policy = data.aws_iam_policy_document.scheduler_access.json
}

resource "aws_scheduler_schedule_group" "main" {
  name = local.name
}

resource "aws_scheduler_schedule" "ingest_daily" {
  #checkov:skip=CKV_AWS_297:Schedule inputs hold no sensitive data; the AWS-owned key is used instead of a paid customer key.
  name                         = "${local.name}-ingest-daily"
  group_name                   = aws_scheduler_schedule_group.main.name
  schedule_expression          = var.ingest_schedule
  schedule_expression_timezone = var.schedule_timezone

  flexible_time_window {
    mode = "OFF"
  }

  target {
    arn      = aws_lambda_function.ingest.arn
    role_arn = aws_iam_role.scheduler.arn
    # <aws.scheduler.scheduled-time> is the same on every retry of one run, so it gives a stable run id.
    input = jsonencode({ sources = var.ingest_sources, scheduled_time = "<aws.scheduler.scheduled-time>" })
    retry_policy {
      maximum_retry_attempts       = 2
      maximum_event_age_in_seconds = 3600
    }
  }
}

resource "aws_scheduler_schedule" "comtrade_monthly" {
  #checkov:skip=CKV_AWS_297:Schedule inputs hold no sensitive data; the AWS-owned key is used instead of a paid customer key.
  count                        = var.comtrade_schedule == "" ? 0 : 1
  name                         = "${local.name}-comtrade-monthly"
  group_name                   = aws_scheduler_schedule_group.main.name
  schedule_expression          = var.comtrade_schedule
  schedule_expression_timezone = var.schedule_timezone

  flexible_time_window {
    mode = "OFF"
  }

  target {
    arn      = aws_lambda_function.ingest.arn
    role_arn = aws_iam_role.scheduler.arn
    input    = jsonencode({ sources = ["comtrade"], scheduled_time = "<aws.scheduler.scheduled-time>" })
    retry_policy {
      maximum_retry_attempts = 1
    }
  }
}

# Universal target: calls EC2 StopInstances directly. Stopping keeps the EBS volume (and its charge);
# it only ends the hourly instance charge. Start the host again with: aws ec2 start-instances ...
resource "aws_scheduler_schedule" "auto_stop" {
  #checkov:skip=CKV_AWS_297:Schedule inputs hold no sensitive data; the AWS-owned key is used instead of a paid customer key.
  count                        = var.auto_stop_schedule == "" ? 0 : 1
  name                         = "${local.name}-ec2-nightly-stop"
  group_name                   = aws_scheduler_schedule_group.main.name
  schedule_expression          = var.auto_stop_schedule
  schedule_expression_timezone = var.schedule_timezone

  flexible_time_window {
    mode = "OFF"
  }

  target {
    arn      = "arn:aws:scheduler:::aws-sdk:ec2:stopInstances"
    role_arn = aws_iam_role.scheduler.arn
    input    = jsonencode({ InstanceIds = [aws_instance.pipeline.id] })
  }
}
