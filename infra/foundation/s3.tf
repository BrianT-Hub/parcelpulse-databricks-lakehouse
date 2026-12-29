data "aws_caller_identity" "current" {}

resource "random_id" "bucket_suffix" {
  byte_length = 3
}

locals {
  bucket_stem        = "${var.name_prefix}-${data.aws_caller_identity.current.account_id}-${random_id.bucket_suffix.hex}"
  data_bucket_name   = "${local.bucket_stem}-data"
  source_bucket_name = "${local.bucket_stem}-airflow"
}

resource "aws_s3_bucket" "data" {
  bucket        = local.data_bucket_name
  force_destroy = var.force_destroy_buckets
}

resource "aws_s3_bucket" "mwaa_source" {
  bucket        = local.source_bucket_name
  force_destroy = var.force_destroy_buckets
}

resource "aws_s3_object" "landing_placeholder" {
  bucket       = aws_s3_bucket.data.id
  key          = "landing/.keep"
  content      = "ParcelPulse landing prefix placeholder.\n"
  content_type = "text/plain"

  depends_on = [
    aws_s3_bucket_ownership_controls.secure["data"],
    aws_s3_bucket_public_access_block.secure["data"],
    aws_s3_bucket_server_side_encryption_configuration.secure["data"],
    aws_s3_bucket_versioning.secure["data"],
  ]
}

resource "aws_s3_bucket_public_access_block" "secure" {
  for_each = {
    data        = aws_s3_bucket.data.id
    mwaa_source = aws_s3_bucket.mwaa_source.id
  }

  bucket                  = each.value
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_ownership_controls" "secure" {
  for_each = {
    data        = aws_s3_bucket.data.id
    mwaa_source = aws_s3_bucket.mwaa_source.id
  }

  bucket = each.value

  rule {
    object_ownership = "BucketOwnerEnforced"
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "secure" {
  for_each = {
    data        = aws_s3_bucket.data.id
    mwaa_source = aws_s3_bucket.mwaa_source.id
  }

  bucket = each.value

  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

resource "aws_s3_bucket_versioning" "secure" {
  for_each = {
    data        = aws_s3_bucket.data.id
    mwaa_source = aws_s3_bucket.mwaa_source.id
  }

  bucket = each.value

  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_bucket_lifecycle_configuration" "secure" {
  for_each = {
    data        = aws_s3_bucket.data.id
    mwaa_source = aws_s3_bucket.mwaa_source.id
  }

  bucket = each.value

  rule {
    id     = "expire-old-noncurrent-versions"
    status = "Enabled"

    filter {}

    noncurrent_version_expiration {
      noncurrent_days = 30
    }
  }

  depends_on = [aws_s3_bucket_versioning.secure]
}

resource "aws_s3_object" "airflow_dag" {
  bucket       = aws_s3_bucket.mwaa_source.id
  key          = "dags/parcelpulse_mwaa.py"
  source       = "${path.module}/../../orchestration/dags/parcelpulse_mwaa.py"
  etag         = filemd5("${path.module}/../../orchestration/dags/parcelpulse_mwaa.py")
  content_type = "text/x-python"
}

resource "aws_s3_object" "airflow_package_init" {
  bucket       = aws_s3_bucket.mwaa_source.id
  key          = "dags/parcelpulse/__init__.py"
  source       = "${path.module}/../../orchestration/dags/parcelpulse/__init__.py"
  etag         = filemd5("${path.module}/../../orchestration/dags/parcelpulse/__init__.py")
  content_type = "text/x-python"
}

resource "aws_s3_object" "airflow_manifest" {
  bucket       = aws_s3_bucket.mwaa_source.id
  key          = "dags/parcelpulse/manifest.py"
  source       = "${path.module}/../../orchestration/dags/parcelpulse/manifest.py"
  etag         = filemd5("${path.module}/../../orchestration/dags/parcelpulse/manifest.py")
  content_type = "text/x-python"
}

resource "aws_s3_object" "airflow_requirements" {
  bucket       = aws_s3_bucket.mwaa_source.id
  key          = "requirements/requirements.txt"
  source       = "${path.module}/../../orchestration/requirements/requirements.txt"
  etag         = filemd5("${path.module}/../../orchestration/requirements/requirements.txt")
  content_type = "text/plain"

  depends_on = [aws_s3_bucket_versioning.secure]
}
