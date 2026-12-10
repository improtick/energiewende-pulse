# Azure foundation: resource group, ADLS Gen2 data lake, Databricks workspace and the identity
# Databricks uses to read and write the lake. Unity Catalog objects live in terraform/databricks (Segment 7c).

data "azurerm_client_config" "current" {} # whoever ran `az login`

locals {
  name = "energiewende-${var.env}"
  tags = { project = "energiewende-pulse", env = var.env, managed_by = "terraform" }
}

resource "azurerm_resource_group" "this" {
  name     = "rg-${local.name}"
  location = var.location
  tags     = local.tags
}

# Storage account names must be globally unique, 3-24 lowercase letters and digits.
resource "random_string" "suffix" {
  length  = 6
  upper   = false
  special = false
}

resource "azurerm_storage_account" "lake" {
  name                            = "stewpulse${var.env}${random_string.suffix.result}"
  resource_group_name             = azurerm_resource_group.this.name
  location                        = azurerm_resource_group.this.location
  account_kind                    = "StorageV2"
  account_tier                    = "Standard"
  account_replication_type        = "LRS"
  is_hns_enabled                  = true # hierarchical namespace = ADLS Gen2
  min_tls_version                 = "TLS1_2"
  allow_nested_items_to_be_public = false
  tags                            = local.tags
}

# landing: raw files from Airflow (SMARD Parquet) · lake: Delta tables for bronze, silver and gold
resource "azurerm_storage_container" "this" {
  for_each              = toset(["landing", "lake", "tfstate"])
  name                  = each.key
  storage_account_id    = azurerm_storage_account.lake.id
  container_access_type = "private"
}

# The managed identity Unity Catalog uses to reach the lake (a "storage credential" in Databricks).
resource "azurerm_databricks_access_connector" "this" {
  name                = "ac-${local.name}"
  resource_group_name = azurerm_resource_group.this.name
  location            = azurerm_resource_group.this.location
  identity {
    type = "SystemAssigned"
  }
  tags = local.tags
}

resource "azurerm_role_assignment" "connector_on_lake" {
  scope                = azurerm_storage_account.lake.id
  role_definition_name = "Storage Blob Data Contributor"
  principal_id         = azurerm_databricks_access_connector.this.identity[0].principal_id
}

# Lets you (and Airflow, signed in as you) upload landing files with your Azure login, no keys needed.
resource "azurerm_role_assignment" "me_on_lake" {
  scope                = azurerm_storage_account.lake.id
  role_definition_name = "Storage Blob Data Contributor"
  principal_id         = data.azurerm_client_config.current.object_id
}

resource "azurerm_databricks_workspace" "this" {
  name                        = "dbw-${local.name}"
  resource_group_name         = azurerm_resource_group.this.name
  location                    = azurerm_resource_group.this.location
  sku                         = var.databricks_sku
  managed_resource_group_name = "rg-${local.name}-dbw-managed"
  # With no_public_ip = true Azure adds a NAT gateway that bills around the clock (about $30+/month).
  # We run Spark on serverless compute, so we turn it off to protect your student credit.
  custom_parameters {
    no_public_ip = false
  }
  tags = local.tags
}
