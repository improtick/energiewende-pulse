output "resource_group" {
  value = azurerm_resource_group.this.name
}

output "storage_account" {
  value = azurerm_storage_account.lake.name
}

output "access_connector_id" {
  value = azurerm_databricks_access_connector.this.id
}

output "databricks_host" {
  value = "https://${azurerm_databricks_workspace.this.workspace_url}"
}
