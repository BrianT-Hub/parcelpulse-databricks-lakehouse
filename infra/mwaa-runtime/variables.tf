variable "aws_region" {
  description = "AWS Region used by MWAA."
  type        = string
  default     = "us-east-1"
}

variable "name_prefix" {
  description = "Prefix used for MWAA runtime resources."
  type        = string
  default     = "parcelpulse-mwaa"
}

variable "state_bucket" {
  description = "Bootstrap S3 bucket containing Terraform remote state."
  type        = string
}

variable "foundation_state_key" {
  description = "Remote-state key produced by the foundation root."
  type        = string
  default     = "parcelpulse/foundation/terraform.tfstate"
}

variable "vpc_cidr" {
  description = "CIDR used by the temporary MWAA VPC."
  type        = string
  default     = "10.42.0.0/16"
}

variable "tags" {
  description = "Tags applied to runtime resources."
  type        = map(string)
  default = {
    Project     = "ParcelPulse"
    ManagedBy   = "Terraform"
    Environment = "mwaa"
    Lifecycle   = "Ephemeral"
    Purpose     = "Portfolio"
  }
}
