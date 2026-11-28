terraform {
  required_version = ">= 1.5.0"

  required_providers {
    # Validated with hashicorp/aws 6.73.0, random 3.9.1, archive 2.8.1 and Terraform 1.17.2.
    aws     = { source = "hashicorp/aws", version = "~> 6.0" }
    random  = { source = "hashicorp/random", version = "~> 3.6" }
    archive = { source = "hashicorp/archive", version = "~> 2.4" }
  }

  # State is local by default (infra/terraform/terraform.tfstate, git-ignored). For a team, move it to
  # an S3 backend with locking AFTER the first apply; see docs/DEPLOYMENT.md, section "Remote state".
}

provider "aws" {
  region  = var.aws_region
  profile = var.aws_profile

  default_tags {
    tags = {
      Project   = var.project_name
      ManagedBy = "terraform"
      DataClass = "portfolio-demo"
    }
  }
}
