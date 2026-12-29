resource "aws_mwaa_environment" "parcelpulse" {
  name               = var.name_prefix
  airflow_version    = "3.3.1"
  environment_class  = "mw1.micro"
  execution_role_arn = aws_iam_role.mwaa_execution.arn
  source_bucket_arn  = data.terraform_remote_state.foundation.outputs.mwaa_source_bucket_arn
  dag_s3_path        = "dags"

  requirements_s3_path           = "requirements/requirements.txt"
  requirements_s3_object_version = data.terraform_remote_state.foundation.outputs.requirements_s3_object_version

  webserver_access_mode           = "PUBLIC_ONLY"
  weekly_maintenance_window_start = "SUN:03:00"

  airflow_configuration_options = {
    "core.default_timezone" = "utc"
    "secrets.backend"       = "airflow.providers.amazon.aws.secrets.secrets_manager.SecretsManagerBackend"
    "secrets.backend_kwargs" = jsonencode({
      connections_prefix         = "airflow/connections"
      connections_lookup_pattern = "^databricks_default$"
      variables_prefix           = "airflow/variables"
      variables_lookup_pattern   = "^parcelpulse_"
    })
  }

  network_configuration {
    security_group_ids = [aws_security_group.mwaa.id]
    subnet_ids         = aws_subnet.private[*].id
  }

  logging_configuration {
    dag_processing_logs {
      enabled   = true
      log_level = "INFO"
    }
    scheduler_logs {
      enabled   = true
      log_level = "INFO"
    }
    task_logs {
      enabled   = true
      log_level = "INFO"
    }
    webserver_logs {
      enabled   = true
      log_level = "INFO"
    }
    worker_logs {
      enabled   = true
      log_level = "INFO"
    }
  }

  depends_on = [
    aws_iam_role_policy.mwaa_execution,
    aws_route.private_internet,
    aws_vpc_endpoint.s3,
  ]
}
