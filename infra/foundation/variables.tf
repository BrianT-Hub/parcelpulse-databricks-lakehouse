variable "aws_region" {
  description = "AWS Region used by S3 and MWAA."
  type        = string
  default     = "us-east-1"
}

variable "name_prefix" {
  description = "Prefix used for project resources."
  type        = string
  default     = "parcelpulse-mwaa"
}

variable "databricks_host" {
  description = "Databricks workspace URL."
  type        = string
}

variable "databricks_profile" {
  description = "Local Databricks CLI profile used by Terraform."
  type        = string
  default     = "parcelpulse"
}

variable "databricks_catalog_name" {
  description = "Isolated catalog used by the MWAA integration."
  type        = string
  default     = "parcelpulse_mwaa"
}

variable "uc_master_role_arn" {
  description = "Databricks Unity Catalog master role ARN for the AWS partition, from the Databricks documentation."
  type        = string

  validation {
    condition     = can(regex("^arn:aws(-[a-z]+)*:iam::[0-9]{12}:role/[A-Za-z0-9_+=,.@/-]+$", var.uc_master_role_arn))
    error_message = "uc_master_role_arn must be a complete AWS IAM role ARN."
  }
}

variable "uc_external_id" {
  description = "Unity Catalog storage credential external ID. Leave null for bootstrap apply, then set the output value and apply again."
  type        = string
  default     = null
  nullable    = true
}

variable "budget_alert_email" {
  description = "Email address subscribed to the USD 10 cost budget alerts."
  type        = string

  validation {
    condition     = can(regex("^[^@\\s]+@[^@\\s]+\\.[^@\\s]+$", var.budget_alert_email))
    error_message = "budget_alert_email must be a non-empty email address."
  }
}

variable "force_destroy_buckets" {
  description = "Allow Terraform to delete non-empty portfolio buckets. Keep false except during an intentional final cleanup."
  type        = bool
  default     = false
}

variable "tags" {
  description = "Tags applied to AWS resources."
  type        = map(string)
  default = {
    Project     = "ParcelPulse"
    ManagedBy   = "Terraform"
    Environment = "mwaa"
    Purpose     = "Portfolio"
  }
}
