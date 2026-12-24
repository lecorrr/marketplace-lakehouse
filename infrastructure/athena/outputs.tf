output "settings" {
  description = "Lines for .env.aws"
  value       = <<-EOT
    MLH_AWS_ATHENA_WORKGROUP=${aws_athena_workgroup.marketplace.name}
  EOT
}
