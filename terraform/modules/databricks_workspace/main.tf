terraform {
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
}

# ─────────────────────────────────────────────────────────────────────
# Variables
# ─────────────────────────────────────────────────────────────────────

variable "resource_group_name" {
  type        = string
  description = "Azure resource group for the Databricks workspace"
}

variable "location" {
  type        = string
  description = "Azure region"
  default     = "uksouth"
}

variable "workspace_name" {
  type        = string
  description = "Databricks workspace name"
}

variable "environment" {
  type        = string
  description = "Deployment environment (dev / staging / prod)"
  validation {
    condition     = contains(["dev", "staging", "prod"], var.environment)
    error_message = "environment must be dev, staging, or prod."
  }
}

variable "vnet_id" {
  type        = string
  description = "ID of the VNet for VNet injection"
}

variable "public_subnet_name" {
  type        = string
  description = "Public subnet name for Databricks VNet injection"
}

variable "private_subnet_name" {
  type        = string
  description = "Private subnet name for Databricks VNet injection"
}

variable "public_subnet_nsg_association_id" {
  type        = string
  description = "NSG association ID for public subnet"
}

variable "private_subnet_nsg_association_id" {
  type        = string
  description = "NSG association ID for private subnet"
}

variable "key_vault_id" {
  type        = string
  description = "Key Vault resource ID for Databricks secret scope"
}

variable "tags" {
  type        = map(string)
  default     = {}
  description = "Resource tags"
}

# ─────────────────────────────────────────────────────────────────────
# Workspace
# ─────────────────────────────────────────────────────────────────────

resource "azurerm_databricks_workspace" "this" {
  name                = var.workspace_name
  resource_group_name = var.resource_group_name
  location            = var.location
  sku                 = "premium"

  custom_parameters {
    no_public_ip                                         = true
    virtual_network_id                                   = var.vnet_id
    public_subnet_name                                   = var.public_subnet_name
    private_subnet_name                                  = var.private_subnet_name
    public_subnet_network_security_group_association_id  = var.public_subnet_nsg_association_id
    private_subnet_network_security_group_association_id = var.private_subnet_nsg_association_id
  }

  tags = merge(var.tags, {
    environment = var.environment
    managed_by  = "terraform"
  })
}

# ─────────────────────────────────────────────────────────────────────
# Cluster Policies
# ─────────────────────────────────────────────────────────────────────

resource "databricks_cluster_policy" "batch_jobs" {
  name = "batch-jobs-${var.environment}"

  definition = jsonencode({
    "autotermination_minutes" = {
      "type"  = "fixed"
      "value" = 20
    }
    "spark_version" = {
      "type"        = "allowlist"
      "values"      = ["13.3.x-scala2.12", "14.3.x-scala2.12"]
      "defaultValue" = "14.3.x-scala2.12"
    }
    "node_type_id" = {
      "type"        = "allowlist"
      "values"      = ["Standard_DS3_v2", "Standard_DS4_v2"]
      "defaultValue" = "Standard_DS3_v2"
    }
    "azure_attributes.availability" = {
      "type"  = "fixed"
      "value" = "SPOT_WITH_FALLBACK_AZURE"
    }
    "autoscale.min_workers" = {
      "type"  = "range"
      "minValue" = 1
      "maxValue" = 4
    }
    "autoscale.max_workers" = {
      "type"  = "range"
      "minValue" = 2
      "maxValue" = 16
    }
  })
}

resource "databricks_cluster_policy" "interactive" {
  name = "interactive-${var.environment}"

  definition = jsonencode({
    "autotermination_minutes" = {
      "type"  = "fixed"
      "value" = 30
    }
    "spark_version" = {
      "type"        = "allowlist"
      "values"      = ["14.3.x-scala2.12"]
      "defaultValue" = "14.3.x-scala2.12"
    }
    "node_type_id" = {
      "type"        = "allowlist"
      "values"      = ["Standard_DS3_v2", "Standard_DS4_v2", "Standard_DS5_v2"]
      "defaultValue" = "Standard_DS3_v2"
    }
    "azure_attributes.availability" = {
      "type"  = "fixed"
      "value" = "ON_DEMAND_AZURE"
    }
    "custom_tags.cost_centre" = {
      "type"  = "regex"
      "pattern" = "[A-Z]{2}-[0-9]{4}"
    }
  })
}

# ─────────────────────────────────────────────────────────────────────
# Secret Scope backed by Azure Key Vault
# ─────────────────────────────────────────────────────────────────────

resource "databricks_secret_scope" "keyvault" {
  name = "keyvault-${var.environment}"

  keyvault_metadata {
    resource_id = var.key_vault_id
    dns_name    = "https://${split("/", var.key_vault_id)[8]}.vault.azure.net/"
  }
}

# ─────────────────────────────────────────────────────────────────────
# Outputs
# ─────────────────────────────────────────────────────────────────────

output "workspace_id" {
  value       = azurerm_databricks_workspace.this.id
  description = "Databricks workspace resource ID"
}

output "workspace_url" {
  value       = "https://${azurerm_databricks_workspace.this.workspace_url}"
  description = "Databricks workspace URL"
}

output "batch_policy_id" {
  value       = databricks_cluster_policy.batch_jobs.id
  description = "Cluster policy ID for batch jobs"
}

output "interactive_policy_id" {
  value       = databricks_cluster_policy.interactive.id
  description = "Cluster policy ID for interactive clusters"
}
