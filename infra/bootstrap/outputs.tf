output "state_bucket_name" {
  description = "S3 bucket used by the foundation and runtime backends."
  value       = aws_s3_bucket.terraform_state.bucket
}

output "foundation_backend_config" {
  description = "Values to copy into foundation/backend.hcl."
  value = {
    bucket       = aws_s3_bucket.terraform_state.bucket
    key          = "parcelpulse/foundation/terraform.tfstate"
    region       = var.aws_region
    use_lockfile = true
    encrypt      = true
  }
}

output "runtime_backend_config" {
  description = "Values to copy into mwaa-runtime/backend.hcl."
  value = {
    bucket       = aws_s3_bucket.terraform_state.bucket
    key          = "parcelpulse/mwaa-runtime/terraform.tfstate"
    region       = var.aws_region
    use_lockfile = true
    encrypt      = true
  }
}
