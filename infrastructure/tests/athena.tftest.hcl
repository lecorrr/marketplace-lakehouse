# The lake with Athena. Everything is made here without an account: the provider only pretends.

mock_provider "aws" {
  mock_data "aws_caller_identity" {
    defaults = { account_id = "123456789012" }
  }
  mock_resource "aws_s3_bucket" {
    defaults = {
      id  = "marketplace-lakehouse-20261223"
      arn = "arn:aws:s3:::marketplace-lakehouse-20261223"
    }
  }
  mock_resource "aws_iam_role" {
    defaults = { arn = "arn:aws:iam::123456789012:role/platform" }
  }
  mock_resource "aws_athena_workgroup" {
    defaults = { arn = "arn:aws:athena:eu-north-1:123456789012:workgroup/marketplace-lakehouse" }
  }
}

run "the_platform_is_told_where_everything_is" {
  assert {
    condition     = output.settings == <<-EOT
      MLH_AWS_REGION=eu-north-1
      MLH_AWS_BUCKET=marketplace-lakehouse-20261223
      MLH_AWS_ROLE=arn:aws:iam::123456789012:role/platform
      MLH_AWS_ATHENA_WORKGROUP=marketplace-lakehouse
    EOT
    error_message = "This would be .env.aws: ${output.settings}"
  }
}

run "nothing_is_made_for_redshift" {
  assert {
    condition     = length(module.athena) == 1 && length(module.redshift) == 0
    error_message = "There are ${length(module.athena)} of Athena and ${length(module.redshift)} of Redshift"
  }
}

run "a_query_that_reads_too_much_is_stopped" {
  module {
    source = "./athena"
  }

  variables {
    bucket  = { name = "lake", arn = "arn:aws:s3:::lake" }
    answers = "athena"
    glue    = "arn:aws:glue:eu-north-1:123456789012"
    role    = "platform"
  }

  assert {
    condition     = aws_athena_workgroup.marketplace.configuration[0].bytes_scanned_cutoff_per_query == 1000000000
    error_message = "One query could read more than a gigabyte."
  }

  # Otherwise whoever asks could choose another place for the answers, and no limit.
  assert {
    condition     = aws_athena_workgroup.marketplace.configuration[0].enforce_workgroup_configuration
    error_message = "Nobody has to go by the workgroup's settings."
  }
}

run "another_engine_is_refused" {
  command = plan

  variables {
    engine = "spark"
  }

  expect_failures = [var.engine]
}
