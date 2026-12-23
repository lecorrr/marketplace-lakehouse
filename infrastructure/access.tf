# Two roles. The platform works with one of them, whoever starts it, and Redshift reads the lake
# with the other. Neither can touch anything in the account that is not of this project.

data "aws_caller_identity" "me" {}

locals {
  account = data.aws_caller_identity.me.account_id
  glue    = "arn:aws:glue:${local.region}:${local.account}"
}

resource "aws_iam_role" "platform" {
  name        = "marketplace-lakehouse-platform"
  description = "Loads the lake, builds its history and asks Redshift"

  # The account itself stands for everybody in it who may take on roles at all.
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { AWS = "arn:aws:iam::${local.account}:root" }
      Action    = "sts:AssumeRole"
    }]
  })
}

resource "aws_iam_role_policy" "platform" {
  name = "the-lake"
  role = aws_iam_role.platform.id
  policy = templatefile("${path.module}/policies/platform.json.tftpl", {
    bucket = aws_s3_bucket.lake.arn
    glue   = local.glue
    secret = aws_redshiftserverless_namespace.marketplace.admin_password_secret_arn
  })
}

resource "aws_iam_role" "redshift" {
  name        = "marketplace-lakehouse-redshift"
  description = "Reads the history from the lake"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = ["redshift.amazonaws.com", "redshift-serverless.amazonaws.com"] }
      Action    = "sts:AssumeRole"
    }]
  })
}

resource "aws_iam_role_policy" "redshift" {
  name = "the-history"
  role = aws_iam_role.redshift.id
  policy = templatefile("${path.module}/policies/redshift.json.tftpl", {
    bucket = aws_s3_bucket.lake.arn
    glue   = local.glue
  })
}
