# The platform works with a role of its own, whoever starts it. It may touch the lake, and what it
# needs of the engine is added in the engine's module. Nothing else in the account is open to it.

data "aws_caller_identity" "me" {}

locals {
  account = data.aws_caller_identity.me.account_id
  glue    = "arn:aws:glue:${local.region}:${local.account}"
}

resource "aws_iam_role" "platform" {
  name        = "marketplace-lakehouse-platform"
  description = "Loads the lake, builds its history and makes the warehouse"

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
  })
}
