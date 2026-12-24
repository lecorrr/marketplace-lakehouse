# Athena has no server that could be left running: it is paid for by what each query reads. What dbt
# makes with it is in the lake, as two more layers.

resource "aws_athena_workgroup" "marketplace" {
  name        = "marketplace-lakehouse"
  description = "Everything that the platform and dbt ask"
  # With the queries that it remembers.
  force_destroy = true

  configuration {
    enforce_workgroup_configuration    = true
    publish_cloudwatch_metrics_enabled = false
    # A query that has gone wrong ends after a gigabyte, which is half a cent.
    bytes_scanned_cutoff_per_query = 1000000000

    engine_version {
      selected_engine_version = "Athena engine version 3"
    }

    result_configuration {
      output_location = "s3://${var.bucket.name}/${var.answers}/"
    }
  }
}

resource "aws_glue_catalog_database" "warehouse" {
  for_each = {
    prep  = "What the marts are made from"
    marts = "What analysts and reports use"
  }

  name         = each.key
  description  = each.value
  location_uri = "s3://${var.bucket.name}/${each.key}"
}

resource "aws_iam_role_policy" "platform" {
  name = "athena"
  role = var.role
  policy = templatefile("${path.module}/platform.json.tftpl", {
    bucket    = var.bucket.arn
    answers   = var.answers
    glue      = var.glue
    workgroup = aws_athena_workgroup.marketplace.arn
  })
}
