output "settings" {
  description = "What the platform has to know, as the text of .env.aws"
  value = join("", concat(
    [<<-EOT
      MLH_AWS_REGION=${local.region}
      MLH_AWS_BUCKET=${aws_s3_bucket.lake.id}
      MLH_AWS_ROLE=${aws_iam_role.platform.arn}
    EOT
    ],
    module.athena[*].settings,
    module.redshift[*].settings,
  ))
}
