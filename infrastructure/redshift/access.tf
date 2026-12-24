# Redshift reads the lake with a role of its own, and the platform signs in with a password that AWS
# has made up.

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
  policy = templatefile("${path.module}/redshift.json.tftpl", {
    bucket = var.bucket
    glue   = var.glue
  })
}

resource "aws_iam_role_policy" "platform" {
  name = "redshift"
  role = var.role
  policy = templatefile("${path.module}/platform.json.tftpl", {
    secret = aws_redshiftserverless_namespace.marketplace.admin_password_secret_arn
  })
}
