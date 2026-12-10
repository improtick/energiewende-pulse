# Same storage container as the Azure stack, its own state file.
terraform {
  backend "azurerm" {
    storage_account_name = "stewpulsedev9iphzr"
    container_name       = "tfstate"
    key                  = "databricks.tfstate"
    use_azuread_auth     = true
  }
}
