variable "databricks_profile" {
  description = "Databricks CLI profile created with `databricks auth login`"
  type        = string
  default     = "energiewende"
}

variable "env" {
  description = "dev or prod"
  type        = string
  default     = "dev"
}

variable "catalogs" {
  description = "Unity Catalog catalog per environment. Keep in sync with common/settings.py."
  type        = map(string)
  default     = { dev = "energiewende_dev", prod = "energiewende" }
}
