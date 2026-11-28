locals {
  name       = var.project_name
  account_id = data.aws_caller_identity.current.account_id
  bucket_arn = aws_s3_bucket.lake.arn
  # Prefix layout (docs/DATA_CONTRACT.md). gold/ is deliberately not pre-created: the crawler only ever
  # sees what a successful pipeline run published.
  marker_prefixes = ["bronze/", "silver/", "quarantine/", "metadata/", "athena-results/", "deployments/"]
}

data "aws_caller_identity" "current" {}
data "aws_partition" "current" {}

resource "random_id" "suffix" {
  byte_length = 4
}

# ---------------------------------------------------------------------------
# S3 data lake: bronze / silver / gold / quarantine / metadata / athena-results / deployments
# ---------------------------------------------------------------------------
resource "aws_s3_bucket" "lake" {
  #checkov:skip=CKV_AWS_18:Server access logging needs a second bucket and adds storage cost; CloudTrail management events cover account activity.
  #checkov:skip=CKV2_AWS_62:No S3 event notifications are used; the pipeline is triggered by the ingest Lambda through SSM.
  #checkov:skip=CKV_AWS_144:Cross-region replication doubles storage cost; Bronze is reproducible from the public sources and versioning protects against overwrites.
  #checkov:skip=CKV_AWS_145:SSE-S3 (AES-256) encryption is enforced; SSE-KMS with a customer key would add per-request and key cost.
  bucket        = "${local.name}-lake-${random_id.suffix.hex}"
  force_destroy = var.force_destroy_bucket
}

resource "aws_s3_bucket_ownership_controls" "lake" {
  bucket = aws_s3_bucket.lake.id
  rule {
    object_ownership = "BucketOwnerEnforced" # ACLs disabled
  }
}

resource "aws_s3_bucket_public_access_block" "lake" {
  bucket                  = aws_s3_bucket.lake.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_versioning" "lake" {
  bucket = aws_s3_bucket.lake.id
  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "lake" {
  bucket = aws_s3_bucket.lake.id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

# Bronze (raw source payloads) is never expired. Derived layers keep 30 days of old versions so a bad
# publish can be rolled back. Athena results are scratch and expire.
resource "aws_s3_bucket_lifecycle_configuration" "lake" {
  bucket     = aws_s3_bucket.lake.id
  depends_on = [aws_s3_bucket_versioning.lake]

  rule {
    id     = "abort-incomplete-uploads"
    status = "Enabled"
    filter {}
    abort_incomplete_multipart_upload {
      days_after_initiation = 7
    }
  }

  dynamic "rule" {
    for_each = toset(["silver/", "gold/", "quarantine/"])
    content {
      id     = "keep-30-days-of-old-versions-${trimsuffix(rule.value, "/")}"
      status = "Enabled"
      filter {
        prefix = rule.value
      }
      noncurrent_version_expiration {
        noncurrent_days = 30
      }
    }
  }

  rule {
    id     = "athena-results-scratch"
    status = "Enabled"
    filter {
      prefix = "athena-results/"
    }
    expiration {
      days = 30
    }
    noncurrent_version_expiration {
      noncurrent_days = 1
    }
  }
}

data "aws_iam_policy_document" "lake_tls_only" {
  statement {
    sid     = "DenyInsecureTransport"
    effect  = "Deny"
    actions = ["s3:*"]
    resources = [
      aws_s3_bucket.lake.arn,
      "${aws_s3_bucket.lake.arn}/*",
    ]

    principals {
      type        = "*"
      identifiers = ["*"]
    }

    condition {
      test     = "Bool"
      variable = "aws:SecureTransport"
      values   = ["false"]
    }
  }

  statement {
    sid     = "DenyOldTls"
    effect  = "Deny"
    actions = ["s3:*"]
    resources = [
      aws_s3_bucket.lake.arn,
      "${aws_s3_bucket.lake.arn}/*",
    ]

    principals {
      type        = "*"
      identifiers = ["*"]
    }

    condition {
      test     = "NumericLessThan"
      variable = "s3:TlsVersion"
      values   = ["1.2"]
    }
  }
}

resource "aws_s3_bucket_policy" "lake" {
  bucket     = aws_s3_bucket.lake.id
  policy     = data.aws_iam_policy_document.lake_tls_only.json
  depends_on = [aws_s3_bucket_public_access_block.lake]
}

resource "aws_s3_object" "prefix_markers" {
  for_each = toset(local.marker_prefixes)

  bucket  = aws_s3_bucket.lake.id
  key     = each.value
  content = ""
}

# Host scripts for the EC2 instance (bootstrap, deploy, pipeline run). Uploaded from the repository so
# a change to a script is a reviewed Terraform change; the instance pulls them at boot and on deploy.
resource "aws_s3_object" "host_scripts" {
  for_each = fileset("${path.module}/../../scripts/ec2", "*.sh")

  bucket       = aws_s3_bucket.lake.id
  key          = "deployments/host/${each.value}"
  source       = "${path.module}/../../scripts/ec2/${each.value}"
  etag         = filemd5("${path.module}/../../scripts/ec2/${each.value}")
  content_type = "text/x-shellscript"
}
