terraform {
  required_providers {
    databricks = {
      source  = "databricks/databricks"
      version = "~> 1.38"
    }
    azurerm = {
      source  = "hashicorp/azurerm"
      version = "~> 3.90"
    }
  }
}

# ─────────────────────────────────────────────────────────────────────
# Variables
# ─────────────────────────────────────────────────────────────────────

variable "metastore_name" {
  type        = string
  description = "Unity Catalog metastore name"
}

variable "storage_account_name" {
  type        = string
  description = "ADLS Gen2 storage account for metastore root"
}

variable "resource_group_name" {
  type        = string
}

variable "location" {
  type    = string
  default = "uksouth"
}

variable "workspace_id" {
  type        = string
  description = "Databricks workspace ID to assign to this metastore"
}

variable "catalogs" {
  type = map(object({
    comment = string
  }))
  description = "Map of catalog names to create under the metastore"
  default = {
    "raw"     = { comment = "Bronze-layer raw data" }
    "curated" = { comment = "Silver and Gold curated datasets" }
  }
}

variable "environment" {
  type = string
}

# ─────────────────────────────────────────────────────────────────────
# Storage for Metastore
# ─────────────────────────────────────────────────────────────────────

resource "azurerm_storage_account" "metastore" {
  name                     = var.storage_account_name
  resource_group_name      = var.resource_group_name
  location                 = var.location
  account_tier             = "Standard"
  account_replication_type = "LRS"
  account_kind             = "StorageV2"
  is_hns_enabled           = true  # ADLS Gen2

  tags = {
    environment = var.environment
    managed_by  = "terraform"
    purpose     = "unity-catalog-metastore"
  }
}

resource "azurerm_storage_container" "metastore" {
  name                  = "metastore"
  storage_account_name  = azurerm_storage_account.metastore.name
  container_access_type = "private"
}

# ─────────────────────────────────────────────────────────────────────
# Unity Catalog Metastore
# ─────────────────────────────────────────────────────────────────────

resource "databricks_metastore" "this" {
  name          = var.metastore_name
  region        = var.location
  storage_root  = "abfss://metastore@${azurerm_storage_account.metastore.name}.dfs.core.windows.net/"
  force_destroy = false
}

resource "databricks_metastore_assignment" "this" {
  metastore_id = databricks_metastore.this.id
  workspace_id = var.workspace_id
}

# ─────────────────────────────────────────────────────────────────────
# Catalogs
# ─────────────────────────────────────────────────────────────────────

resource "databricks_catalog" "this" {
  for_each     = var.catalogs
  metastore_id = databricks_metastore.this.id
  name         = each.key
  comment      = each.value.comment

  properties = {
    environment = var.environment
  }

  depends_on = [databricks_metastore_assignment.this]
}

# ─────────────────────────────────────────────────────────────────────
# Schemas within each catalog
# ─────────────────────────────────────────────────────────────────────

resource "databricks_schema" "bronze" {
  catalog_name = databricks_catalog.this["raw"].name
  name         = "bronze"
  comment      = "Raw landed data — no transformations applied"
  depends_on   = [databricks_catalog.this]
}

resource "databricks_schema" "silver" {
  catalog_name = databricks_catalog.this["curated"].name
  name         = "silver"
  comment      = "Cleansed and deduped data"
  depends_on   = [databricks_catalog.this]
}

resource "databricks_schema" "gold" {
  catalog_name = databricks_catalog.this["curated"].name
  name         = "gold"
  comment      = "Aggregated, business-ready datasets"
  depends_on   = [databricks_catalog.this]
}

# ─────────────────────────────────────────────────────────────────────
# Outputs
# ─────────────────────────────────────────────────────────────────────

output "metastore_id" {
  value = databricks_metastore.this.id
}

output "catalog_names" {
  value = [for c in databricks_catalog.this : c.name]
}

output "storage_account_id" {
  value = azurerm_storage_account.metastore.id
}
