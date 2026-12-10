terraform {
  required_version = ">= 1.9.0"
  required_providers {
    azurerm = { source = "hashicorp/azurerm", version = "~> 5.16" }
    random  = { source = "hashicorp/random", version = "~> 3.9" }
  }
}

provider "azurerm" {
  features {}
  subscription_id = var.subscription_id
  # The resource providers were registered once with `az provider register` (Segment 7a).
  resource_provider_registrations = "none"
}
