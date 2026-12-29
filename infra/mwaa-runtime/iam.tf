data "aws_caller_identity" "current" {}

data "terraform_remote_state" "foundation" {
  backend = "s3"
  config = {
    bucket       = var.state_bucket
    key          = var.foundation_state_key
    region       = var.aws_region
    use_lockfile = true
    encrypt      = true
  }
}

data "aws_iam_policy_document" "mwaa_assume_role" {
  statement {
    effect  = "Allow"
    actions = ["sts:AssumeRole"]

    principals {
      type = "Service"
      identifiers = [
        "airflow.amazonaws.com",
        "airflow-env.amazonaws.com",
      ]
    }
  }
}

resource "aws_iam_role" "mwaa_execution" {
  name               = "${var.name_prefix}-execution"
  assume_role_policy = data.aws_iam_policy_document.mwaa_assume_role.json
}

data "aws_iam_policy_document" "mwaa_execution" {
  statement {
    sid       = "PublishAirflowMetrics"
    effect    = "Allow"
    actions   = ["airflow:PublishMetrics"]
    resources = ["arn:aws:airflow:${var.aws_region}:${data.aws_caller_identity.current.account_id}:environment/${var.name_prefix}"]
  }

  statement {
    sid       = "ReadAccountPublicAccessBlock"
    effect    = "Allow"
    actions   = ["s3:GetAccountPublicAccessBlock"]
    resources = ["*"]
  }

  statement {
    sid    = "ReadMwaaSourceBucket"
    effect = "Allow"
    actions = [
      "s3:GetBucketLocation",
      "s3:GetBucketPublicAccessBlock",
      "s3:GetBucketVersioning",
      "s3:ListBucket",
    ]
    resources = [data.terraform_remote_state.foundation.outputs.mwaa_source_bucket_arn]
  }

  statement {
    sid     = "ReadMwaaSourceObjects"
    effect  = "Allow"
    actions = ["s3:GetObject", "s3:GetObjectVersion"]
    resources = [
      "${data.terraform_remote_state.foundation.outputs.mwaa_source_bucket_arn}/*"
    ]
  }

  statement {
    sid       = "ReadDataBucketLocation"
    effect    = "Allow"
    actions   = ["s3:GetBucketLocation"]
    resources = [data.terraform_remote_state.foundation.outputs.data_bucket_arn]
  }

  statement {
    sid     = "ListDataControlPrefix"
    effect  = "Allow"
    actions = ["s3:ListBucket"]
    resources = [
      data.terraform_remote_state.foundation.outputs.data_bucket_arn
    ]

    condition {
      test     = "StringLike"
      variable = "s3:prefix"
      values   = ["control", "control/*", "landing/parcel_windows/*"]
    }
  }

  statement {
    sid     = "ReadBatchObjectsAndControlMarkers"
    effect  = "Allow"
    actions = ["s3:GetObject"]
    resources = [
      "${data.terraform_remote_state.foundation.outputs.data_bucket_arn}/control/*",
      "${data.terraform_remote_state.foundation.outputs.data_bucket_arn}/landing/parcel_windows/*",
    ]
  }

  statement {
    sid       = "WriteControlMarkers"
    effect    = "Allow"
    actions   = ["s3:PutObject"]
    resources = ["${data.terraform_remote_state.foundation.outputs.data_bucket_arn}/control/*"]
  }

  statement {
    sid    = "WriteAirflowLogs"
    effect = "Allow"
    actions = [
      "logs:CreateLogGroup",
      "logs:CreateLogStream",
      "logs:DescribeLogGroups",
      "logs:DescribeLogStreams",
      "logs:GetLogEvents",
      "logs:GetLogGroupFields",
      "logs:GetLogRecord",
      "logs:GetQueryResults",
      "logs:PutLogEvents",
    ]
    resources = [
      "arn:aws:logs:${var.aws_region}:${data.aws_caller_identity.current.account_id}:log-group:airflow-${var.name_prefix}-*"
    ]
  }

  statement {
    sid       = "UseMwaaQueues"
    effect    = "Allow"
    actions   = ["sqs:ChangeMessageVisibility", "sqs:DeleteMessage", "sqs:GetQueueAttributes", "sqs:GetQueueUrl", "sqs:ReceiveMessage", "sqs:SendMessage"]
    resources = ["arn:aws:sqs:${var.aws_region}:*:airflow-celery-*"]
  }

  statement {
    sid       = "UseAwsOwnedKmsKeysForMwaa"
    effect    = "Allow"
    actions   = ["kms:Decrypt", "kms:DescribeKey", "kms:GenerateDataKey*"]
    resources = ["*"]

    condition {
      test     = "StringLike"
      variable = "kms:ViaService"
      values   = ["sqs.${var.aws_region}.amazonaws.com"]
    }
  }

  statement {
    sid    = "ReadAirflowSecrets"
    effect = "Allow"
    actions = [
      "secretsmanager:DescribeSecret",
      "secretsmanager:GetSecretValue",
    ]
    resources = [
      data.terraform_remote_state.foundation.outputs.databricks_connection_secret_arn,
      data.terraform_remote_state.foundation.outputs.data_bucket_variable_secret_arn,
      data.terraform_remote_state.foundation.outputs.job_id_variable_secret_arn,
    ]
  }
}

resource "aws_iam_role_policy" "mwaa_execution" {
  name   = "${var.name_prefix}-execution"
  role   = aws_iam_role.mwaa_execution.id
  policy = data.aws_iam_policy_document.mwaa_execution.json
}
