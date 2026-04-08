terraform {
  required_version = ">= 1.7"

  required_providers {
    azurerm = {
      source  = "hashicorp/azurerm"
      version = "~> 3.90"
    }
    databricks = {
      source  = "databricks/databricks"
      version = "~> 1.38"
    }
  }

  backend "azurerm" {
    resource_group_name  = "tfstate-rg"
    storage_account_name = "tfstatedevops"
    container_name       = "tfstate"
    key                  = "databricks-platform/dev.tfstate"
  }
}

provider "azurerm" {
  features {}
}

provider "databricks" {
  azure_workspace_resource_id = module.networking.vnet_id  # resolved after first apply
  host                        = module.workspace.workspace_url
}

locals {
  environment = "dev"
  location    = "uksouth"
  tags = {
    environment = local.environment
    project     = "databricks-platform-poc"
    owner       = "platform-team"
    managed_by  = "terraform"
  }
}

resource "azurerm_resource_group" "this" {
  name     = "rg-databricks-${local.environment}"
  location = local.location
  tags     = local.tags
}

resource "azurerm_key_vault" "this" {
  name                        = "kv-dbx-${local.environment}-poc"
  location                    = local.location
  resource_group_name         = azurerm_resource_group.this.name
  tenant_id                   = data.azurerm_client_config.current.tenant_id
  sku_name                    = "standard"
  purge_protection_enabled    = false
  soft_delete_retention_days  = 7
  tags                        = local.tags
}

data "azurerm_client_config" "current" {}

module "networking" {
  source              = "../../modules/networking"
  resource_group_name = azurerm_resource_group.this.name
  location            = local.location
  vnet_name           = "vnet-databricks-${local.environment}"
  environment         = local.environment
  tags                = local.tags
}

module "workspace" {
  source              = "../../modules/databricks_workspace"
  resource_group_name = azurerm_resource_group.this.name
  location            = local.location
  workspace_name      = "dbx-${local.environment}-poc"
  environment         = local.environment

  vnet_id                                   = module.networking.vnet_id
  public_subnet_name                        = module.networking.public_subnet_name
  private_subnet_name                       = module.networking.private_subnet_name
  public_subnet_nsg_association_id          = module.networking.public_subnet_nsg_association_id
  private_subnet_nsg_association_id         = module.networking.private_subnet_nsg_association_id
  key_vault_id                              = azurerm_key_vault.this.id
  tags                                      = local.tags
}

module "unity_catalog" {
  source               = "../../modules/unity_catalog"
  metastore_name       = "metastore-${local.environment}"
  storage_account_name = "adlsdbxdev001poc"
  resource_group_name  = azurerm_resource_group.this.name
  location             = local.location
  workspace_id         = module.workspace.workspace_id
  environment          = local.environment
}

output "workspace_url"   { value = module.workspace.workspace_url }
output "metastore_id"    { value = module.unity_catalog.metastore_id }
