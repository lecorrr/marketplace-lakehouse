output "settings" {
  description = "Lines for .env.aws"
  value       = <<-EOT
    MLH_AWS_REDSHIFT_HOST=${aws_redshiftserverless_workgroup.marketplace.endpoint[0].address}
    MLH_AWS_REDSHIFT_PORT=${aws_redshiftserverless_workgroup.marketplace.endpoint[0].port}
    MLH_AWS_REDSHIFT_DATABASE=${aws_redshiftserverless_namespace.marketplace.db_name}
    MLH_AWS_REDSHIFT_SECRET=${aws_redshiftserverless_namespace.marketplace.admin_password_secret_arn}
    MLH_AWS_REDSHIFT_ROLE=${aws_iam_role.redshift.arn}
  EOT
}
