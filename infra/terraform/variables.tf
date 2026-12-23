variable "aws_region" {
  description = "AWS Region for all resources. ap-south-1 (Mumbai) is the default for this India-focused project; every service used is available there."
  type        = string
  default     = "ap-south-1"
}

variable "aws_profile" {
  description = "AWS CLI profile name (SSO or IAM Identity Center). Leave null to use AWS_PROFILE or the default credential chain. Never put access keys in Terraform."
  type        = string
  default     = null
}

variable "project_name" {
  description = "Prefix used in resource names."
  type        = string
  default     = "ev-supply-gap"

  validation {
    condition     = can(regex("^[a-z][a-z0-9-]{2,24}$", var.project_name))
    error_message = "project_name must be 3-25 lowercase letters, digits or hyphens."
  }
}

# ----------------------------------------------------------------------------- EC2
variable "instance_type" {
  description = "EC2 size for Kafka + Spark (local mode) + dashboard + MCP on one host. 8 GiB RAM is the practical minimum: Spark driver 2 GiB, Kafka 1 GiB, OS and Docker about 1.5 GiB, dashboard and MCP about 1 GiB. t3a.large = 2 vCPU / 8 GiB."
  type        = string
  default     = "t3a.large"
}

variable "cpu_credits" {
  description = "Burstable CPU credit mode. 'standard' never bills extra (the CPU is throttled when credits run out); 'unlimited' can add charges for sustained use."
  type        = string
  default     = "standard"

  validation {
    condition     = contains(["standard", "unlimited"], var.cpu_credits)
    error_message = "cpu_credits must be standard or unlimited."
  }
}

variable "root_volume_gb" {
  description = "Encrypted gp3 root volume size in GB (Docker images, Kafka log, Spark scratch, local lake copy)."
  type        = number
  default     = 30

  validation {
    condition     = var.root_volume_gb >= 20 && var.root_volume_gb <= 200
    error_message = "root_volume_gb must be between 20 and 200."
  }
}

variable "compose_version" {
  description = "Docker Compose plugin release installed on the host (downloaded from GitHub and checked against compose_sha256)."
  type        = string
  default     = "v5.7.1"
}

variable "compose_sha256" {
  description = "SHA-256 of docker-compose-linux-x86_64 for compose_version (from the release's .sha256 file). The bootstrap refuses a binary that does not match."
  type        = string
  default     = "af426722a8af5de812fcee30cc1c39f0639f5f723cbadefb25e5d4db054064cf"
}

variable "allowed_cidrs" {
  description = "Exception only: single trusted IPs (x.x.x.x/32) allowed to reach the dashboard port directly. Empty (default) = no inbound rule at all; use SSM port forwarding instead. Note that Docker publishes the dashboard on 127.0.0.1 unless DASHBOARD_BIND is changed on the host."
  type        = list(string)
  default     = []

  validation {
    condition     = alltrue([for c in var.allowed_cidrs : can(regex("^\\d+\\.\\d+\\.\\d+\\.\\d+/32$", c))])
    error_message = "Each allowed_cidrs entry must be a single address in /32 form."
  }
}

variable "dashboard_port" {
  description = "Port of the Streamlit dashboard on the EC2 host."
  type        = number
  default     = 8501
}

variable "mcp_port" {
  description = "Port of the MCP streamable-HTTP server on the EC2 host (published on 127.0.0.1 only)."
  type        = number
  default     = 8765
}

variable "enable_streaming" {
  description = "Run the Kafka services (GDELT poller and Kafka-to-S3 consumer) on the host."
  type        = bool
  default     = true
}

# ----------------------------------------------------------------------------- schedules
variable "schedule_timezone" {
  description = "IANA time zone for every schedule."
  type        = string
  default     = "Asia/Kolkata"
}

variable "ingest_schedule" {
  description = "EventBridge Scheduler expression for the daily batch ingest (Open-Meteo + GDELT). Default 06:30 IST every day."
  type        = string
  default     = "cron(30 6 * * ? *)"
}

variable "ingest_sources" {
  description = "Sources the daily schedule fetches."
  type        = list(string)
  default     = ["open_meteo", "gdelt_doc"]

  validation {
    condition     = alltrue([for s in var.ingest_sources : contains(["open_meteo", "gdelt_doc", "comtrade"], s)])
    error_message = "Known sources: open_meteo, gdelt_doc, comtrade."
  }
}

variable "comtrade_schedule" {
  description = "Schedule for the monthly UN Comtrade pull (keyless preview unless a key is stored in Parameter Store). Empty string disables it."
  type        = string
  default     = "cron(0 7 5 * ? *)"
}

variable "pipeline_trigger" {
  description = "'ssm': after new Bronze data lands, the Lambda asks SSM Run Command to run the pipeline on the EC2 host (skipped if the host is stopped). 'none': run the pipeline by hand or at host boot."
  type        = string
  default     = "ssm"

  validation {
    condition     = contains(["ssm", "none"], var.pipeline_trigger)
    error_message = "pipeline_trigger must be ssm or none."
  }
}

variable "auto_stop_schedule" {
  description = "Schedule that stops the EC2 host every night to save cost (it is never terminated). Empty string disables it."
  type        = string
  default     = "cron(0 23 * * ? *)"
}

# ----------------------------------------------------------------------------- Lambda, logs, Athena
variable "lambda_runtime" {
  description = "Lambda Python runtime. python3.13 is supported by AWS until at least June 2029 (check the Lambda runtimes page before changing)."
  type        = string
  default     = "python3.13"
}

variable "lambda_reserved_concurrency" {
  description = "Reserved concurrency for the ingest Lambda. -1 = unreserved (default; works on new accounts whose concurrency limit is 10). Set 1 to forbid parallel runs if your account allows reservations."
  type        = number
  default     = -1
}

variable "log_retention_days" {
  description = "CloudWatch Logs retention for the Lambda, SSM command output and container logs."
  type        = number
  default     = 14
}

variable "athena_bytes_scanned_cutoff" {
  description = "Per-query scan limit for the Athena workgroup in bytes (minimum 10 MB). Default 2 GiB (at most about US$0.01 per query): the Gold tables are a few MB, the UN_TRADE Comext table is a few GB."
  type        = number
  default     = 2147483648

  validation {
    condition     = var.athena_bytes_scanned_cutoff >= 10485760
    error_message = "Athena requires at least 10 MB (10485760 bytes)."
  }
}

# ----------------------------------------------------------------------------- cost and alerts
variable "monthly_budget_usd" {
  description = "Monthly AWS Budgets amount in USD. Alerts at 50% and 80% actual and 100% forecast. A budget ALERTS; it does not stop or cap spending."
  type        = number
  default     = 25
}

variable "budget_email" {
  description = "E-mail address for budget and alarm notifications (SNS sends a confirmation e-mail first)."
  type        = string

  validation {
    condition     = can(regex("^[^@\\s]+@[^@\\s]+\\.[^@\\s]+$", var.budget_email))
    error_message = "budget_email must be an e-mail address."
  }
}

variable "force_destroy_bucket" {
  description = "false (default) makes terraform destroy fail while the bucket holds data, so data is never deleted by accident. Set true only after taking a backup and deciding to delete everything."
  type        = bool
  default     = false
}

variable "catalog_mode" {
  description = <<-EOT
    How Gold tables get into the Glue Data Catalog for Athena.
    "crawler": a Glue crawler (with a security configuration) runs after a Gold schema change.
    "direct":  no crawler; the pipeline creates/updates one Glue table per Gold folder from the Parquet
               schema. Use this when the account is not allowed to use Glue crawlers (new accounts can get
               "AccessDeniedException: Account ... is denied access" from CreateSecurityConfiguration/CreateCrawler).
  EOT
  type        = string
  default     = "crawler"

  validation {
    condition     = contains(["crawler", "direct"], var.catalog_mode)
    error_message = "catalog_mode must be \"crawler\" or \"direct\"."
  }
}

# ----------------------------------------------------------------------------- UN_TRADE_BIG_DATA
variable "untrade_comtrade_schedule" {
  description = "Schedule for the UN_TRADE Comtrade Lambda (period = the month six months back). Empty string disables the schedule; the Lambda can still be run by hand."
  type        = string
  default     = "cron(0 8 6 * ? *)"
}

variable "untrade_comtrade_period" {
  description = "Default YYYYMM period of the UN_TRADE Comtrade Lambda when an invocation gives none (the project's own default)."
  type        = string
  default     = "202501"

  validation {
    condition     = can(regex("^[0-9]{6}$", var.untrade_comtrade_period))
    error_message = "untrade_comtrade_period must be YYYYMM."
  }
}

variable "untrade_comtrade_flow" {
  description = "Trade flow for the UN_TRADE Comtrade Lambda: X (US exports, the project's default) or M (US imports)."
  type        = string
  default     = "X"

  validation {
    condition     = contains(["X", "M"], var.untrade_comtrade_flow)
    error_message = "untrade_comtrade_flow must be X or M."
  }
}
