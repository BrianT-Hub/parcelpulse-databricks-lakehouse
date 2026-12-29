variable "aws_region" {
  description = "AWS Region used by ParcelPulse."
  type        = string
  default     = "us-east-1"
}

variable "name_prefix" {
  description = "Prefix used for globally unique resource names."
  type        = string
  default     = "parcelpulse"
}

variable "tags" {
  description = "Tags applied to resources."
  type        = map(string)
  default = {
    Project   = "ParcelPulse"
    ManagedBy = "Terraform"
    Purpose   = "Portfolio"
  }
}
