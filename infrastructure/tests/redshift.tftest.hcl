# The lake with Redshift. Everything is made here without an account: the provider only pretends.

mock_provider "aws" {
  mock_data "aws_caller_identity" {
    defaults = { account_id = "123456789012" }
  }
  mock_data "aws_availability_zones" {
    defaults = { names = ["eu-north-1a", "eu-north-1b", "eu-north-1c"] }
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
  mock_resource "aws_redshiftserverless_namespace" {
    defaults = { admin_password_secret_arn = "arn:aws:secretsmanager:eu-north-1:123456789012:secret:made-by-redshift" }
  }
  mock_resource "aws_redshiftserverless_workgroup" {
    defaults = {
      arn      = "arn:aws:redshift-serverless:eu-north-1:123456789012:workgroup/marketplace-lakehouse"
      endpoint = [{ address = "warehouse.example", port = 5439, vpc_endpoint = [] }]
    }
  }
}

variables {
  engine     = "redshift"
  my_address = "203.0.113.7"
}

run "the_platform_is_told_where_everything_is" {
  override_resource {
    target = module.redshift[0].aws_iam_role.redshift
    values = { arn = "arn:aws:iam::123456789012:role/redshift" }
  }

  assert {
    condition     = output.settings == <<-EOT
      MLH_AWS_REGION=eu-north-1
      MLH_AWS_BUCKET=marketplace-lakehouse-20261223
      MLH_AWS_ROLE=arn:aws:iam::123456789012:role/platform
      MLH_AWS_REDSHIFT_HOST=warehouse.example
      MLH_AWS_REDSHIFT_PORT=5439
      MLH_AWS_REDSHIFT_DATABASE=marketplace
      MLH_AWS_REDSHIFT_SECRET=arn:aws:secretsmanager:eu-north-1:123456789012:secret:made-by-redshift
      MLH_AWS_REDSHIFT_ROLE=arn:aws:iam::123456789012:role/redshift
    EOT
    error_message = "This would be .env.aws: ${output.settings}"
  }

  assert {
    condition     = length(module.athena) == 0
    error_message = "Athena is there too"
  }
}

run "an_open_door_is_refused" {
  command = plan

  variables {
    my_address = "0.0.0.0/0"
  }

  expect_failures = [var.my_address]
}

run "nobody_knows_whom_to_let_in" {
  command = plan

  variables {
    my_address = null
  }

  expect_failures = [var.my_address]
}

run "one_address_is_let_in" {
  module {
    source = "./redshift"
  }

  variables {
    bucket = "arn:aws:s3:::lake"
    glue   = "arn:aws:glue:eu-north-1:123456789012"
    role   = "platform"
  }

  assert {
    condition     = aws_vpc_security_group_ingress_rule.me.cidr_ipv4 == "203.0.113.7/32"
    error_message = "Redshift is open to ${aws_vpc_security_group_ingress_rule.me.cidr_ipv4}"
  }
}

run "computing_stops_at_the_limits" {
  module {
    source = "./redshift"
  }

  variables {
    bucket          = "arn:aws:s3:::lake"
    glue            = "arn:aws:glue:eu-north-1:123456789012"
    role            = "platform"
    rpu_hours_a_day = 2
  }

  assert {
    condition = {
      for period, limit in aws_redshiftserverless_usage_limit.computing : period => "${limit.breach_action} at ${limit.amount}"
    } == { daily = "deactivate at 2", monthly = "deactivate at 20" }
    error_message = "Redshift would go on."
  }
}

run "half_an_hour_is_no_limit" {
  command = plan

  module {
    source = "./redshift"
  }

  variables {
    bucket            = "arn:aws:s3:::lake"
    glue              = "arn:aws:glue:eu-north-1:123456789012"
    role              = "platform"
    rpu_hours_a_day   = 0.5
    rpu_hours_a_month = 0
  }

  expect_failures = [var.rpu_hours_a_day, var.rpu_hours_a_month]
}
