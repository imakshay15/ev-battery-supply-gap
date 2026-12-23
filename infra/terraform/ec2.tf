# ---------------------------------------------------------------------------
# EC2 Docker host: Kafka (1 broker), Spark local mode, MCP server, dashboard.
# One host = development/portfolio deployment, not high availability.
# ---------------------------------------------------------------------------
data "aws_iam_policy_document" "ec2_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["ec2.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "ec2" {
  name               = "${local.name}-ec2-role"
  assume_role_policy = data.aws_iam_policy_document.ec2_assume.json
}

# AWS-managed policy required by the SSM Agent for Session Manager, Run Command and port forwarding.
# It contains ssm/ssmmessages/ec2messages actions on "*", which AWS requires for agent registration;
# the custom policy below is where data access is scoped.
resource "aws_iam_role_policy_attachment" "ec2_ssm" {
  role       = aws_iam_role.ec2.name
  policy_arn = "arn:${data.aws_partition.current.partition}:iam::aws:policy/AmazonSSMManagedInstanceCore"
}

data "aws_iam_policy_document" "ec2_access" {
  statement {
    sid       = "ListLakePrefixes"
    actions   = ["s3:ListBucket"]
    resources = [local.bucket_arn]
    condition {
      test     = "StringLike"
      variable = "s3:prefix"
      values   = ["bronze/*", "silver/*", "gold/*", "quarantine/*", "metadata/*", "deployments/*", "athena-results/*"]
    }
  }

  statement {
    sid     = "ReadInputsAndPublished"
    actions = ["s3:GetObject"]
    resources = [
      "${local.bucket_arn}/bronze/*", "${local.bucket_arn}/metadata/*", "${local.bucket_arn}/deployments/*",
      "${local.bucket_arn}/silver/*", "${local.bucket_arn}/gold/*", "${local.bucket_arn}/athena-results/*",
    ]
  }

  statement {
    sid     = "WriteDerivedLayersAndStream"
    actions = ["s3:PutObject", "s3:AbortMultipartUpload"]
    resources = [
      "${local.bucket_arn}/silver/*", "${local.bucket_arn}/gold/*", "${local.bucket_arn}/quarantine/*",
      "${local.bucket_arn}/metadata/*", "${local.bucket_arn}/bronze/news_stream/*", "${local.bucket_arn}/athena-results/*",
      "${local.bucket_arn}/bronze/untrade/procurement_stream/*", # UN_TRADE Kafka consumer output
      "${local.bucket_arn}/bronze/untrade/comext/*",             # UN_TRADE Eurostat Comext monthly files
    ]
  }

  statement {
    sid       = "ReplaceDerivedTables"
    actions   = ["s3:DeleteObject"]
    resources = ["${local.bucket_arn}/silver/*", "${local.bucket_arn}/gold/*", "${local.bucket_arn}/quarantine/*"]
  }

  dynamic "statement" {
    for_each = local.use_crawler ? [1] : []
    content {
      sid       = "RefreshCatalog"
      actions   = ["glue:StartCrawler", "glue:GetCrawler"]
      resources = [aws_glue_crawler.gold[0].arn]
    }
  }

  # Direct mode: the pipeline registers the Gold tables itself (only in the project's Gold database).
  dynamic "statement" {
    for_each = local.use_crawler ? [] : [1]
    content {
      sid     = "RegisterGoldTables"
      actions = ["glue:CreateTable", "glue:UpdateTable"]
      resources = [
        "arn:${data.aws_partition.current.partition}:glue:${var.aws_region}:${local.account_id}:catalog",
        aws_glue_catalog_database.gold.arn,
        "arn:${data.aws_partition.current.partition}:glue:${var.aws_region}:${local.account_id}:table/${aws_glue_catalog_database.gold.name}/*",
      ]
    }
  }

  # UN_TRADE: the host registers its Silver tables in the project's untrade database only.
  statement {
    sid     = "UntradeCatalog"
    actions = ["glue:GetDatabase", "glue:GetTable", "glue:GetTables", "glue:CreateTable", "glue:UpdateTable"]
    resources = [
      "arn:${data.aws_partition.current.partition}:glue:${var.aws_region}:${local.account_id}:catalog",
      aws_glue_catalog_database.untrade.arn,
      "arn:${data.aws_partition.current.partition}:glue:${var.aws_region}:${local.account_id}:table/${aws_glue_catalog_database.untrade.name}/*",
    ]
  }

  statement {
    sid       = "QueryGoldForSmokeTest"
    actions   = ["athena:StartQueryExecution", "athena:GetQueryExecution", "athena:GetQueryResults"]
    resources = [aws_athena_workgroup.main.arn]
  }

  statement {
    sid     = "ReadGoldCatalog"
    actions = ["glue:GetDatabase", "glue:GetTable", "glue:GetTables", "glue:GetPartitions"]
    resources = [
      "arn:${data.aws_partition.current.partition}:glue:${var.aws_region}:${local.account_id}:catalog",
      aws_glue_catalog_database.gold.arn,
      "arn:${data.aws_partition.current.partition}:glue:${var.aws_region}:${local.account_id}:table/${aws_glue_catalog_database.gold.name}/*",
    ]
  }

  statement {
    sid       = "ReadOwnParameters"
    actions   = ["ssm:GetParameter"]
    resources = ["arn:${data.aws_partition.current.partition}:ssm:${var.aws_region}:${local.account_id}:parameter/${local.name}/*"]
  }

  statement {
    sid       = "ContainerLogs"
    actions   = ["logs:CreateLogStream", "logs:PutLogEvents", "logs:DescribeLogStreams"]
    resources = ["${aws_cloudwatch_log_group.app.arn}:*"]
  }
}

resource "aws_iam_role_policy" "ec2_access" {
  name   = "lake-and-catalog-access"
  role   = aws_iam_role.ec2.id
  policy = data.aws_iam_policy_document.ec2_access.json
}

resource "aws_iam_instance_profile" "ec2" {
  name = "${local.name}-ec2-profile"
  role = aws_iam_role.ec2.name
}

data "aws_vpc" "default" {
  default = true
}

data "aws_subnets" "default" {
  filter {
    name   = "vpc-id"
    values = [data.aws_vpc.default.id]
  }
  filter {
    name   = "default-for-az"
    values = ["true"]
  }
}

resource "aws_security_group" "ec2" {
  #checkov:skip=CKV_AWS_382:Egress is required for package installs, public data APIs and AWS endpoints; see the comment on the egress block.
  name        = "${local.name}-ec2-sg"
  description = "No inbound by default (access through SSM). Optional dashboard port for single /32 addresses."
  vpc_id      = data.aws_vpc.default.id

  dynamic "ingress" {
    for_each = length(var.allowed_cidrs) > 0 ? [1] : []
    content {
      description = "Dashboard from explicitly allowed single addresses"
      from_port   = var.dashboard_port
      to_port     = var.dashboard_port
      protocol    = "tcp"
      cidr_blocks = var.allowed_cidrs
    }
  }

  # Outbound HTTPS is needed for OS/Docker packages, public APIs (GDELT, Open-Meteo, Comtrade) and AWS
  # endpoints (SSM, S3, Glue). Restricting egress would require VPC endpoints (about USD 7-8 per endpoint
  # per month each) or a NAT/proxy, which this portfolio deployment avoids on cost grounds.
  egress {
    description = "All outbound"
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }
}

data "aws_ssm_parameter" "al2023" {
  name = "/aws/service/ami-amazon-linux-latest/al2023-ami-kernel-default-x86_64"
}

resource "aws_instance" "pipeline" {
  #checkov:skip=CKV_AWS_88:Public IP gives outbound internet without a NAT gateway (about USD 30+/month). No inbound rule exists; access is through SSM.
  #checkov:skip=CKV_AWS_126:Detailed (1-minute) monitoring costs extra; 5-minute basic metrics and the status-check alarm are enough here.
  ami                         = data.aws_ssm_parameter.al2023.value
  instance_type               = var.instance_type
  subnet_id                   = data.aws_subnets.default.ids[0]
  vpc_security_group_ids      = [aws_security_group.ec2.id]
  iam_instance_profile        = aws_iam_instance_profile.ec2.name
  associate_public_ip_address = true # outbound internet without a NAT gateway; no inbound is allowed
  ebs_optimized               = true
  monitoring                  = false

  credit_specification {
    cpu_credits = var.cpu_credits
  }

  metadata_options {
    http_endpoint               = "enabled"
    http_tokens                 = "required" # IMDSv2 only
    http_put_response_hop_limit = 2          # containers on the Docker bridge need one extra hop to reach the role credentials
    instance_metadata_tags      = "disabled"
  }

  root_block_device {
    volume_size           = var.root_volume_gb
    volume_type           = "gp3"
    encrypted             = true
    delete_on_termination = true
  }

  user_data = templatefile("${path.module}/templates/user_data.sh.tftpl", {
    bucket          = aws_s3_bucket.lake.bucket
    region          = var.aws_region
    compose_version = var.compose_version
    compose_sha256  = var.compose_sha256
    project         = local.name
    crawler         = local.use_crawler ? aws_glue_crawler.gold[0].name : ""
    app_log_group   = aws_cloudwatch_log_group.app.name
    mcp_token_param = "/${local.name}/mcp_token"
    athena_wg       = aws_athena_workgroup.main.name
    glue_database   = aws_glue_catalog_database.gold.name
    streaming       = var.enable_streaming ? "streaming" : ""
  })

  # Changing user data must not replace the instance (that would delete the local Kafka log and lake
  # cache). Host updates go through the evsg-deploy SSM document instead.
  user_data_replace_on_change = false

  lifecycle {
    # associate_public_ip_address: AWS reports false while the instance is stopped (a stopped instance has no
    # public IP). Without this, every plan made at night, after the auto-stop, would replace the server.
    ignore_changes = [ami, user_data, associate_public_ip_address]
  }

  depends_on = [aws_s3_object.host_scripts]

  tags = {
    Name = "${local.name}-pipeline"
  }
}
