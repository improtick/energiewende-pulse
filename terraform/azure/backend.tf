# State lives in the lake's storage account, container "tfstate". Sign-in is your `az login` (Entra ID),
# no storage keys. Blob leases lock the state, so two runs can never write it at the same time.
terraform {
  backend "azurerm" {
    storage_account_name = "stewpulsedev9iphzr"
    container_name       = "tfstate"
    key                  = "azure.tfstate"
    use_azuread_auth     = true
  }
}
