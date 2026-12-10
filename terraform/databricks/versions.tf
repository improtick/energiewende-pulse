terraform {
  required_version = ">= 1.9.0"
  required_providers {
    databricks = { source = "databricks/databricks", version = "~> 1.110" }
    random     = { source = "hashicorp/random", version = "~> 3.9" }
  }
}

# Reads the workspace URL from the Azure stack and signs in with your CLI profile
# (`databricks auth login --profile energiewende`, Segment 7b).
data "terraform_remote_state" "azure" {
  backend = "local"
  config = {
    path = "../azure/terraform.tfstate"
  }
}

provider "databricks" {
  host    = data.terraform_remote_state.azure.outputs.databricks_host
  profile = var.databricks_profile
}
