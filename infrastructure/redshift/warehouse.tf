# Redshift Serverless. It costs money only while it computes, and it wakes up for every question.

resource "aws_redshiftserverless_namespace" "marketplace" {
  namespace_name        = "marketplace-lakehouse"
  db_name               = "marketplace"
  manage_admin_password = true
  iam_roles             = [aws_iam_role.redshift.arn]
}

resource "aws_redshiftserverless_workgroup" "marketplace" {
  workgroup_name = "marketplace-lakehouse"
  namespace_name = aws_redshiftserverless_namespace.marketplace.namespace_name

  # The smallest size in Stockholm. AWS would otherwise choose one by how fast it wants to be.
  base_capacity = 4
  price_performance_target {
    enabled = false
  }

  publicly_accessible = true
  subnet_ids          = aws_subnet.warehouse[*].id
  security_group_ids  = [aws_security_group.warehouse.id]

  config_parameter {
    parameter_key   = "require_ssl"
    parameter_value = "true"
  }

  # A query that has gone wrong ends after half an hour by itself.
  config_parameter {
    parameter_key   = "max_query_execution_time"
    parameter_value = "1800"
  }

  # An address on the internet needs the way there first.
  depends_on = [aws_route_table_association.warehouse]
}

resource "aws_redshiftserverless_usage_limit" "computing" {
  for_each = { daily = var.rpu_hours_a_day, monthly = var.rpu_hours_a_month }

  resource_arn  = aws_redshiftserverless_workgroup.marketplace.arn
  usage_type    = "serverless-compute"
  period        = each.key
  amount        = each.value
  breach_action = "deactivate"
}
