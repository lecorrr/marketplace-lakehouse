# One of the two. The lake is the same with either, and both read the same history in it.

locals {
  # Where in the bucket Athena writes down its answers.
  answers = "athena"
}

module "athena" {
  source = "./athena"
  count  = var.engine == "athena" ? 1 : 0

  bucket  = { name = aws_s3_bucket.lake.id, arn = aws_s3_bucket.lake.arn }
  answers = local.answers
  glue    = local.glue
  role    = aws_iam_role.platform.id
}

module "redshift" {
  source = "./redshift"
  count  = var.engine == "redshift" ? 1 : 0

  bucket     = aws_s3_bucket.lake.arn
  glue       = local.glue
  role       = aws_iam_role.platform.id
  my_address = var.my_address
}
