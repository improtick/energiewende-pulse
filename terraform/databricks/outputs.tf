output "catalog" {
  value = databricks_catalog.this.name
}

output "landing_volume" {
  value = "/Volumes/${databricks_catalog.this.name}/bronze/landing"
}

output "secret_scope" {
  value = databricks_secret_scope.this.name
}
