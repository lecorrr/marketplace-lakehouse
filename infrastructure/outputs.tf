output "settings" {
  description = "What the platform has to know, as the text of .env.aws"
  value       = <<-EOT
    MLH_AWS_REGION=${local.region}
    MLH_AWS_BUCKET=${aws_s3_bucket.lake.id}
    MLH_AWS_ROLE=${aws_iam_role.platform.arn}
    MLH_AWS_REDSHIFT_HOST=${aws_redshiftserverless_workgroup.marketplace.endpoint[0].address}
    MLH_AWS_REDSHIFT_PORT=${aws_redshiftserverless_workgroup.marketplace.endpoint[0].port}
    MLH_AWS_REDSHIFT_DATABASE=${aws_redshiftserverless_namespace.marketplace.db_name}
    MLH_AWS_REDSHIFT_SECRET=${aws_redshiftserverless_namespace.marketplace.admin_password_secret_arn}
    MLH_AWS_REDSHIFT_ROLE=${aws_iam_role.redshift.arn}
  EOT
}
