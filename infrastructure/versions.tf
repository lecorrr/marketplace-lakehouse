# The state stays in this folder, because one person runs this from one machine. There is no secret
# in it: AWS makes up Redshift's password and keeps it.
terraform {
  required_version = ">= 1.11"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.75"
    }
  }
}

provider "aws" {
  region = local.region

  default_tags {
    tags = { Project = "marketplace-lakehouse" }
  }
}
