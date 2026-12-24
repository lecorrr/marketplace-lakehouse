# The lake: a bucket for the files of all tables, and a database in Glue for each of its layers. The
# tables themselves are the platform's.

resource "aws_s3_bucket" "lake" {
  bucket_prefix = "marketplace-lakehouse-"
  # All of it can be loaded again from the shop, so it goes with the rest.
  force_destroy = true
}

resource "aws_s3_bucket_public_access_block" "lake" {
  bucket                  = aws_s3_bucket.lake.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_policy" "lake" {
  bucket = aws_s3_bucket.lake.id
  policy = templatefile("${path.module}/policies/bucket.json.tftpl", {
    bucket = aws_s3_bucket.lake.arn
  })
  # S3 refuses to change both at the same time.
  depends_on = [aws_s3_bucket_public_access_block.lake]
}

resource "aws_s3_bucket_lifecycle_configuration" "lake" {
  bucket = aws_s3_bucket.lake.id

  rule {
    id     = "unfinished-uploads"
    status = "Enabled"
    filter {}

    abort_incomplete_multipart_upload {
      days_after_initiation = 1
    }
  }

  # Athena writes down the answer to every question, and it is read once.
  rule {
    id     = "answers"
    status = "Enabled"
    filter {
      prefix = "${local.answers}/"
    }

    expiration {
      days = 1
    }
  }
}

resource "aws_glue_catalog_database" "loaded" {
  name         = "bronze"
  description  = "Everything as it was loaded"
  location_uri = "s3://${aws_s3_bucket.lake.id}/bronze"
}

resource "aws_glue_catalog_database" "history" {
  name         = "history"
  description  = "Every version of everything"
  location_uri = "s3://${aws_s3_bucket.lake.id}/history"
}
