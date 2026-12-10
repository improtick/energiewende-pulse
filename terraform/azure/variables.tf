variable "subscription_id" {
  description = "Azure subscription ID (az account show --query id -o tsv)"
  type        = string
}

variable "location" {
  description = "Azure region. Must be allowed by your subscription and support Databricks serverless."
  type        = string
  default     = "southeastasia"
}

variable "env" {
  description = "Environment name, used in resource names"
  type        = string
  default     = "dev"
}

variable "databricks_sku" {
  description = "premium is needed for Unity Catalog. (trial is not allowed on Azure for Students.)"
  type        = string
  default     = "premium"
  validation {
    condition     = contains(["trial", "premium"], var.databricks_sku)
    error_message = "Unity Catalog needs trial or premium."
  }
}
