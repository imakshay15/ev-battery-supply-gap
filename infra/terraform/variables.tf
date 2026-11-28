variable "aws_region" {
  description = "AWS Region for all resources."
  type        = string
  default     = "ap-southeast-2"
}

variable "aws_profile" {
  description = "AWS CLI profile name. Leave null to use AWS_PROFILE or the default chain."
  type        = string
  default     = null
}

variable "project_name" {
  description = "Prefix used in resource names."
  type        = string
  default     = "ev-supply-gap"
}

variable "instance_type" {
  description = "EC2 size for Kafka + Spark (local mode). Needs about 4 GB RAM or more."
  type        = string
  default     = "t3.medium"
}

variable "root_volume_gb" {
  description = "Disk size of the EC2 server in GB."
  type        = number
  default     = 30
}

variable "compose_version" {
  description = "Docker Compose release tag. Check it exists on github.com/docker/compose/releases."
  type        = string
  default     = "v2.29.7"
}

variable "allowed_cidrs" {
  description = "Your public IP as a /32 (for example 203.0.113.10/32) to open the dashboard port. Empty list = no inbound access at all."
  type        = list(string)
  default     = []
}

variable "dashboard_port" {
  description = "Port of the dashboard on the EC2 server."
  type        = number
  default     = 8501
}

variable "ingest_schedule" {
  description = "EventBridge schedule for the Lambda, for example rate(1 day)."
  type        = string
  default     = "rate(1 day)"
}

variable "lambda_handler" {
  description = "file.function of the Lambda entry point inside lambda_src/."
  type        = string
  default     = "handler.lambda_handler"
}

variable "monthly_budget_usd" {
  description = "Monthly cost limit in USD. You get an e-mail at 80 percent actual and 100 percent forecast."
  type        = number
  default     = 25
}

variable "budget_email" {
  description = "E-mail address for budget alerts."
  type        = string
}

variable "force_destroy_bucket" {
  description = "true lets terraform destroy delete a bucket that still holds data. Set false for real data."
  type        = bool
  default     = true
}
