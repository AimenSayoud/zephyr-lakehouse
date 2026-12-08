variable "project_name" {
  description = "Short lowercase project identifier for ADLS Gen2 naming."
  type        = string
  default     = "zephyrlake"
}

variable "environment" {
  description = "Deployment environment (dev, staging, prod)."
  type        = string
  default     = "dev"
}

variable "location" {
  description = "Azure region (default West Europe / Netherlands)."
  type        = string
  default     = "westeurope"
}
