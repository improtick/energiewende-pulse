# Unity Catalog on top of the Azure lake: credential -> external locations -> catalog -> schemas -> volumes.

locals {
  account  = data.terraform_remote_state.azure.outputs.storage_account
  catalog  = var.catalogs[var.env]
  lake_url = "abfss://lake@${local.account}.dfs.core.windows.net/"
  land_url = "abfss://landing@${local.account}.dfs.core.windows.net/"
}

# The access connector's managed identity, registered in Unity Catalog.
resource "databricks_storage_credential" "lake" {
  name    = "energiewende_${var.env}_lake"
  comment = "Managed identity of the Azure access connector (Terraform: terraform/azure)"
  azure_managed_identity {
    access_connector_id = data.terraform_remote_state.azure.outputs.access_connector_id
  }
}

resource "databricks_external_location" "lake" {
  name            = "energiewende_${var.env}_lake"
  url             = local.lake_url
  credential_name = databricks_storage_credential.lake.name
  comment         = "Delta tables of all layers"
}

resource "databricks_external_location" "landing" {
  name            = "energiewende_${var.env}_landing"
  url             = local.land_url
  credential_name = databricks_storage_credential.lake.name
  comment         = "Raw files uploaded by Airflow"
}

# Managed tables of this catalog live in your own lake container, not in Databricks' default storage.
resource "databricks_catalog" "this" {
  name          = local.catalog
  storage_root  = "${local.lake_url}${local.catalog}"
  comment       = "Energiewende Pulse (${var.env})"
  force_destroy = true # lets `terraform destroy` remove it with its tables
  depends_on    = [databricks_external_location.lake]
}

resource "databricks_schema" "layer" {
  for_each     = toset(["bronze", "silver", "gold"])
  catalog_name = databricks_catalog.this.name
  name         = each.key
  comment      = "${each.key} layer"
}

# /Volumes/<catalog>/bronze/landing = the landing container, where Airflow uploads SMARD files.
resource "databricks_volume" "landing" {
  name             = "landing"
  catalog_name     = databricks_catalog.this.name
  schema_name      = databricks_schema.layer["bronze"].name
  volume_type      = "EXTERNAL"
  storage_location = "${local.land_url}${var.env}"
  comment          = "Raw landing files (SMARD Parquet)"
  depends_on       = [databricks_external_location.landing]
}

# /Volumes/<catalog>/bronze/checkpoints = where streaming jobs record their progress.
resource "databricks_volume" "checkpoints" {
  name         = "checkpoints"
  catalog_name = databricks_catalog.this.name
  schema_name  = databricks_schema.layer["bronze"].name
  volume_type  = "MANAGED"
  comment      = "Structured Streaming checkpoints"
}

# Secrets for the jobs: the salt that pseudonymises e-mail and VIN in Silver.
resource "databricks_secret_scope" "this" {
  name = "energiewende_${var.env}"
}

resource "random_password" "pii_salt" {
  length  = 48
  special = false
}

resource "databricks_secret" "pii_salt" {
  scope        = databricks_secret_scope.this.name
  key          = "pii_salt"
  string_value = random_password.pii_salt.result
}
