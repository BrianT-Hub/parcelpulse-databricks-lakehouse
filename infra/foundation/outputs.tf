output "data_bucket_name" {
  value = aws_s3_bucket.data.bucket
}

output "data_bucket_arn" {
  value = aws_s3_bucket.data.arn
}

output "mwaa_source_bucket_name" {
  value = aws_s3_bucket.mwaa_source.bucket
}

output "mwaa_source_bucket_arn" {
  value = aws_s3_bucket.mwaa_source.arn
}

output "requirements_s3_object_version" {
  value = aws_s3_object.airflow_requirements.version_id
}

output "databricks_connection_secret_arn" {
  value = aws_secretsmanager_secret.databricks_connection.arn
}

output "data_bucket_variable_secret_arn" {
  value = aws_secretsmanager_secret.data_bucket_variable.arn
}

output "job_id_variable_secret_arn" {
  value = aws_secretsmanager_secret.job_id_variable.arn
}

output "databricks_service_principal_application_id" {
  value = databricks_service_principal.orchestrator.application_id
}

output "uc_storage_credential_external_id" {
  description = "After the bootstrap apply, copy this into uc_external_id and apply again to tighten the IAM trust policy."
  value       = databricks_storage_credential.s3.aws_iam_role[0].external_id
}

output "s3_external_volume_path" {
  value = (
    var.uc_external_id == null
    ? "Run the second apply with uc_external_id first."
    : "/Volumes/${databricks_catalog.mwaa.name}/bronze/${databricks_volume.s3_landing[0].name}"
  )
}
