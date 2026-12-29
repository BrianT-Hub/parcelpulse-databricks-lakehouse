resource "aws_secretsmanager_secret" "databricks_connection" {
  name        = "airflow/connections/databricks_default"
  description = "Airflow Databricks service-principal OAuth connection. Value is injected outside Terraform."
}

resource "aws_secretsmanager_secret" "data_bucket_variable" {
  name        = "airflow/variables/parcelpulse_data_bucket"
  description = "Airflow variable containing the ParcelPulse data bucket name."
}

resource "aws_secretsmanager_secret_version" "data_bucket_variable" {
  secret_id     = aws_secretsmanager_secret.data_bucket_variable.id
  secret_string = aws_s3_bucket.data.bucket
}

resource "aws_secretsmanager_secret" "job_id_variable" {
  name        = "airflow/variables/parcelpulse_databricks_job_id"
  description = "Airflow variable containing the DAB-deployed MWAA target Job ID. Value is injected after deployment."
}

resource "aws_budgets_budget" "portfolio" {
  name         = "${var.name_prefix}-monthly-cost-guardrail"
  budget_type  = "COST"
  limit_amount = "10"
  limit_unit   = "USD"
  time_unit    = "MONTHLY"

  dynamic "notification" {
    for_each = toset([50, 80, 100])
    content {
      comparison_operator        = "GREATER_THAN"
      threshold                  = notification.value
      threshold_type             = "PERCENTAGE"
      notification_type          = "FORECASTED"
      subscriber_email_addresses = [var.budget_alert_email]
    }
  }
}
