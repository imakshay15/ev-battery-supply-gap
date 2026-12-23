# ---------------------------------------------------------------------------
# Glue Data Catalog + crawler (catalogs Gold only; it is not the ETL engine) and Athena workgroup.
# ---------------------------------------------------------------------------
resource "aws_glue_catalog_database" "gold" {
  name        = replace("${local.name}_gold", "-", "_")
  description = "Gold decision tables of the EV supply-gap project (Parquet in s3://<bucket>/gold/)"
}

data "aws_iam_policy_document" "glue_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["glue.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "glue" {
  name               = "${local.name}-glue-role"
  assume_role_policy = data.aws_iam_policy_document.glue_assume.json
}

# AWS-managed service policy for crawlers (catalog updates, CloudWatch logs). Its S3 permissions only
# cover buckets named aws-glue-*, so access to this lake is granted below and limited to gold/.
resource "aws_iam_role_policy_attachment" "glue_service" {
  role       = aws_iam_role.glue.name
  policy_arn = "arn:${data.aws_partition.current.partition}:iam::aws:policy/service-role/AWSGlueServiceRole"
}

data "aws_iam_policy_document" "glue_gold_read" {
  statement {
    sid       = "ListGold"
    actions   = ["s3:ListBucket"]
    resources = [local.bucket_arn]
    condition {
      test     = "StringLike"
      variable = "s3:prefix"
      values   = ["gold/*", "gold"]
    }
  }

  statement {
    sid       = "ReadGold"
    actions   = ["s3:GetObject"]
    resources = ["${local.bucket_arn}/gold/*"]
  }
}

resource "aws_iam_role_policy" "glue_gold_read" {
  name   = "gold-read"
  role   = aws_iam_role.glue.id
  policy = data.aws_iam_policy_document.glue_gold_read.json
}

locals {
  use_crawler = var.catalog_mode == "crawler"
}

resource "aws_glue_security_configuration" "crawler" {
  count = local.use_crawler ? 1 : 0
  #checkov:skip=CKV_AWS_99:S3 encryption is on; CloudWatch and bookmark encryption need a customer KMS key (cost) and protect nothing sensitive here.
  name = "${local.name}-crawler-security"
  encryption_configuration {
    s3_encryption {
      s3_encryption_mode = "SSE-S3"
    }
    cloudwatch_encryption {
      cloudwatch_encryption_mode = "DISABLED" # KMS for crawler logs would need a customer key (cost); logs hold no data values
    }
    job_bookmarks_encryption {
      job_bookmarks_encryption_mode = "DISABLED" # no Glue jobs or bookmarks are used
    }
  }
}

resource "aws_glue_crawler" "gold" {
  count                  = local.use_crawler ? 1 : 0
  name                   = "${local.name}-gold-crawler"
  database_name          = aws_glue_catalog_database.gold.name
  role                   = aws_iam_role.glue.arn
  description            = "Started by the pipeline after a successful Gold publish. No schedule of its own."
  security_configuration = aws_glue_security_configuration.crawler[0].name

  s3_target {
    path       = "s3://${aws_s3_bucket.lake.bucket}/gold/"
    exclusions = ["**/_SUCCESS", "**/*.crc", "_csv/**", "**/_*"]
  }

  # One table per folder s3://bucket/gold/<table>/ (bucket = level 1, gold = 2, table = 3), so tables
  # with similar schemas are never merged into one.
  configuration = jsonencode({
    Version  = 1.0
    Grouping = { TableLevelConfiguration = 3 }
    CrawlerOutput = {
      Partitions = { AddOrUpdateBehavior = "InheritFromTable" }
    }
  })

  schema_change_policy {
    delete_behavior = "LOG"
    update_behavior = "UPDATE_IN_DATABASE"
  }

  recrawl_policy {
    recrawl_behavior = "CRAWL_EVERYTHING"
  }
}

resource "aws_athena_workgroup" "main" {
  name          = local.name
  description   = "SQL on the Gold layer. Encrypted results and a per-query scan limit."
  force_destroy = true # only deletes saved query history, never lake data

  configuration {
    enforce_workgroup_configuration    = true
    publish_cloudwatch_metrics_enabled = true
    bytes_scanned_cutoff_per_query     = var.athena_bytes_scanned_cutoff

    engine_version {
      selected_engine_version = "AUTO"
    }

    result_configuration {
      output_location = "s3://${aws_s3_bucket.lake.bucket}/athena-results/"

      encryption_configuration {
        encryption_option = "SSE_S3"
      }
    }
  }
}

# Saved example queries (athena_sql/*.sql) appear under "Saved queries" in the Athena console.
resource "aws_athena_named_query" "examples" {
  for_each = fileset("${path.module}/../../athena_sql", "*.sql")

  name      = trimsuffix(each.value, ".sql")
  workgroup = aws_athena_workgroup.main.id
  database  = aws_glue_catalog_database.gold.name
  query     = file("${path.module}/../../athena_sql/${each.value}")
}
