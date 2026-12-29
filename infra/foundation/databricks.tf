locals {
  uc_role_name = "${var.name_prefix}-uc-read"
}

data "aws_iam_policy_document" "uc_bootstrap_trust" {
  statement {
    sid     = "UnityCatalogBootstrap"
    effect  = "Allow"
    actions = ["sts:AssumeRole"]

    principals {
      type        = "AWS"
      identifiers = [var.uc_master_role_arn]
    }
  }
}

data "databricks_aws_unity_catalog_assume_role_policy" "s3" {
  count = var.uc_external_id == null ? 0 : 1

  aws_account_id = data.aws_caller_identity.current.account_id
  role_name      = local.uc_role_name
  external_id    = var.uc_external_id
}

resource "aws_iam_role" "databricks_s3" {
  name = local.uc_role_name
  assume_role_policy = (
    var.uc_external_id == null
    ? data.aws_iam_policy_document.uc_bootstrap_trust.json
    : data.databricks_aws_unity_catalog_assume_role_policy.s3[0].json
  )
}

data "aws_iam_policy_document" "databricks_s3_read" {
  statement {
    sid       = "ReadLandingBucketLocation"
    effect    = "Allow"
    actions   = ["s3:GetBucketLocation"]
    resources = [aws_s3_bucket.data.arn]
  }

  statement {
    sid       = "ListLandingPrefix"
    effect    = "Allow"
    actions   = ["s3:ListBucket"]
    resources = [aws_s3_bucket.data.arn]

    condition {
      test     = "StringLike"
      variable = "s3:prefix"
      values   = ["landing", "landing/*"]
    }
  }

  statement {
    sid       = "ReadLandingObjects"
    effect    = "Allow"
    actions   = ["s3:GetObject", "s3:GetObjectVersion"]
    resources = ["${aws_s3_bucket.data.arn}/landing/*"]
  }

  statement {
    sid       = "AllowSelfAssumeRole"
    effect    = "Allow"
    actions   = ["sts:AssumeRole"]
    resources = [aws_iam_role.databricks_s3.arn]
  }
}

resource "aws_iam_role_policy" "databricks_s3_read" {
  name   = "${var.name_prefix}-s3-read"
  role   = aws_iam_role.databricks_s3.id
  policy = data.aws_iam_policy_document.databricks_s3_read.json
}

resource "databricks_service_principal" "orchestrator" {
  display_name               = "parcelpulse-mwaa-orchestrator"
  active                     = true
  workspace_access           = true
  allow_cluster_create       = false
  allow_instance_pool_create = false
}

resource "databricks_catalog" "mwaa" {
  name          = var.databricks_catalog_name
  comment       = "Isolated ParcelPulse catalog orchestrated by AWS MWAA."
  force_destroy = false
  properties = {
    purpose = "portfolio-orchestration"
  }
  # The catalog is bootstrapped with Databricks Default Storage and then
  # imported. Databricks owns the internal storage root lifecycle.
  lifecycle {
    ignore_changes = [storage_root]
  }
}

resource "databricks_grant" "orchestrator_catalog" {
  catalog    = databricks_catalog.mwaa.name
  principal  = databricks_service_principal.orchestrator.application_id
  privileges = ["ALL_PRIVILEGES"]
}

data "databricks_current_user" "deployer" {}

resource "databricks_directory" "mwaa_bundle_files" {
  path = "/ParcelPulse/.bundle/parcelpulse/mwaa/files"
}

resource "databricks_permissions" "mwaa_bundle_files" {
  directory_path = databricks_directory.mwaa_bundle_files.path

  access_control {
    user_name        = data.databricks_current_user.deployer.user_name
    permission_level = "CAN_MANAGE"
  }

  access_control {
    service_principal_name = databricks_service_principal.orchestrator.application_id
    permission_level       = "CAN_READ"
  }
}

resource "databricks_schema" "schemas" {
  for_each = toset(["bronze", "silver", "gold", "ops"])

  catalog_name = databricks_catalog.mwaa.name
  name         = each.value
  comment      = "ParcelPulse ${each.value} schema managed by Terraform."
}

resource "databricks_volume" "pipeline_state" {
  name         = "pipeline_state"
  catalog_name = databricks_catalog.mwaa.name
  schema_name  = databricks_schema.schemas["ops"].name
  volume_type  = "MANAGED"
  comment      = "Auto Loader schema and checkpoint state for ParcelPulse MWAA."
}

resource "databricks_storage_credential" "s3" {
  name            = "${var.name_prefix}-s3-read"
  comment         = "Read-only credential for the ParcelPulse S3 landing zone."
  read_only       = true
  skip_validation = var.uc_external_id == null

  aws_iam_role {
    role_arn = aws_iam_role.databricks_s3.arn
  }

  depends_on = [aws_iam_role_policy.databricks_s3_read]
}

resource "databricks_external_location" "landing" {
  count = var.uc_external_id == null ? 0 : 1

  name            = "${var.name_prefix}-landing"
  url             = "s3://${aws_s3_bucket.data.bucket}/landing"
  credential_name = databricks_storage_credential.s3.id
  comment         = "Read-only ParcelPulse S3 landing prefix."
  read_only       = true

  depends_on = [
    aws_s3_object.landing_placeholder,
  ]
}

resource "databricks_volume" "s3_landing" {
  count = var.uc_external_id == null ? 0 : 1

  name             = "s3_landing"
  catalog_name     = databricks_catalog.mwaa.name
  schema_name      = databricks_schema.schemas["bronze"].name
  volume_type      = "EXTERNAL"
  storage_location = databricks_external_location.landing[0].url
  comment          = "External volume exposing synthetic S3 landing files."
}
